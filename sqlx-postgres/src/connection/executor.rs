use crate::describe::Describe;
use crate::error::Error;
use crate::executor::{Execute, Executor};
use crate::io::{PortalId, StatementId};
use crate::logger::QueryLogger;
use crate::message::{
    self, BackendMessageFormat, Bind, Close, CommandComplete, DataRow, ParameterDescription, Parse,
    ParseComplete, Query, RowDescription,
};
use crate::statement::PgStatementMetadata;
use crate::types::Oid;
use crate::{
    statement::PgStatement, PgArguments, PgConnection, PgQueryResult, PgRow, PgTypeInfo,
    PgValueFormat, Postgres,
};
use futures_core::future::BoxFuture;
use futures_core::stream::BoxStream;
use futures_core::Stream;
use futures_util::TryStreamExt;
use sqlx_core::arguments::Arguments;
use sqlx_core::Either;
use std::{borrow::Cow, collections::VecDeque, pin::pin, sync::Arc};

async fn prepare(
    conn: &mut PgConnection,
    sql: &str,
    parameters: &[PgTypeInfo],
    metadata: Option<Arc<PgStatementMetadata>>,
    persistent: bool,
    // the caller writes Bind, Execute and Sync as soon as this returns
    bind_follows: bool,
) -> Result<(StatementId, Arc<PgStatementMetadata>), Error> {
    let id = if persistent {
        let id = conn.inner.next_statement_id;
        conn.inner.next_statement_id = id.next();
        id
    } else {
        StatementId::UNNAMED
    };

    // build a list of type OIDs to send to the database in the PARSE command
    // we have not yet started the query sequence, so we are *safe* to cleanly make
    // additional queries here to get any missing OIDs

    let mut param_types = Vec::with_capacity(parameters.len());

    for ty in parameters {
        param_types.push(conn.resolve_type_id(&ty.0).await?);
    }

    // flush and wait until we are re-ready
    conn.wait_until_ready().await?;

    if bind_follows && id == StatementId::UNNAMED {
        return match prepare_before_bind(conn, sql, &param_types, metadata).await {
            Ok(metadata) => Ok((id, metadata)),
            Err(error) => {
                // after an error the server discards messages until a Sync; send it and
                // drain to ReadyForQuery so the connection stays usable
                let _ = conn.wait_until_ready().await;
                Err(error)
            }
        };
    }

    // next we send the PARSE command to the server
    conn.inner.stream.write_msg(Parse {
        param_types: &param_types,
        query: sql,
        statement: id,
    })?;

    if metadata.is_none() {
        // get the statement columns and parameters
        conn.inner
            .stream
            .write_msg(message::Describe::Statement(id))?;
    }

    // we ask for the server to immediately send us the result of the PARSE command
    conn.write_sync();
    conn.inner.stream.flush().await?;

    // indicates that the SQL query string is now successfully parsed and has semantic validity
    conn.inner.stream.recv_expect::<ParseComplete>().await?;

    let metadata = if let Some(metadata) = metadata {
        // each SYNC produces one READY FOR QUERY
        conn.recv_ready_for_query().await?;

        // we already have metadata
        metadata
    } else {
        let parameters = recv_desc_params(conn).await?;

        let rows = recv_desc_rows(conn).await?;

        // each SYNC produces one READY FOR QUERY
        conn.recv_ready_for_query().await?;

        let parameters = conn.handle_parameter_description(parameters).await?;

        let (columns, column_names) = conn.handle_row_description(rows, true).await?;

        // ensure that if we did fetch custom data, we wait until we are fully ready before
        // continuing
        conn.wait_until_ready().await?;

        Arc::new(PgStatementMetadata {
            parameters,
            columns,
            column_names: Arc::new(column_names),
        })
    };

    Ok((id, metadata))
}

/// Parses (and describes) the unnamed statement for a Bind that follows at once.
///
/// Ends with Flush, not Sync: Parse, Describe, Bind, Execute and the closing Sync then form one
/// implicit transaction, which a pooler in transaction mode keeps on one server connection.
/// After a Sync it may bind on another server, whose unnamed statement is not this one.
async fn prepare_before_bind(
    conn: &mut PgConnection,
    sql: &str,
    param_types: &[Oid],
    metadata: Option<Arc<PgStatementMetadata>>,
) -> Result<Arc<PgStatementMetadata>, Error> {
    write_unnamed_parse(conn, sql, param_types, metadata.is_none()).await?;
    conn.inner.stream.recv_expect::<ParseComplete>().await?;

    if let Some(metadata) = metadata {
        return Ok(metadata);
    }

    let parameters = recv_desc_params(conn).await?;
    let rows = recv_desc_rows(conn).await?;

    // looking up a type this connection has not seen is a query of its own, which would
    // replace the unnamed statement: end this sequence, look the types up, then parse again
    let known = |oid: &Oid| conn.knows_type(*oid);
    let lookups = !parameters.types.iter().all(known)
        || rows
            .as_ref()
            .is_some_and(|rows| !rows.fields.iter().all(|field| known(&field.data_type_id)));

    if lookups {
        conn.write_sync();
        conn.wait_until_ready().await?;
    }

    let parameters = conn.handle_parameter_description(parameters).await?;
    let (columns, column_names) = conn.handle_row_description(rows, true).await?;

    if lookups {
        conn.wait_until_ready().await?;
        write_unnamed_parse(conn, sql, param_types, false).await?;
        conn.inner.stream.recv_expect::<ParseComplete>().await?;
    }

    Ok(Arc::new(PgStatementMetadata {
        parameters,
        columns,
        column_names: Arc::new(column_names),
    }))
}

async fn write_unnamed_parse(
    conn: &mut PgConnection,
    sql: &str,
    param_types: &[Oid],
    describe: bool,
) -> Result<(), Error> {
    conn.inner.stream.write_msg(Parse {
        param_types,
        query: sql,
        statement: StatementId::UNNAMED,
    })?;

    if describe {
        conn.inner
            .stream
            .write_msg(message::Describe::Statement(StatementId::UNNAMED))?;
    }

    // ask for ParseComplete (and the description) without ending the implicit transaction
    conn.inner.stream.write_msg(message::Flush)?;
    conn.inner.pending_sync = true;

    conn.inner.stream.flush().await?;

    Ok(())
}

async fn recv_desc_params(conn: &mut PgConnection) -> Result<ParameterDescription, Error> {
    conn.inner.stream.recv_expect().await
}

async fn recv_desc_rows(conn: &mut PgConnection) -> Result<Option<RowDescription>, Error> {
    let rows: Option<RowDescription> = match conn.inner.stream.recv().await? {
        // describes the rows that will be returned when the statement is eventually executed
        message if message.format == BackendMessageFormat::RowDescription => {
            Some(message.decode()?)
        }

        // no data would be returned if this statement was executed
        message if message.format == BackendMessageFormat::NoData => None,

        message => {
            return Err(err_protocol!(
                "expecting RowDescription or NoData but received {:?}",
                message.format
            ));
        }
    };

    Ok(rows)
}

impl PgConnection {
    // wait for CloseComplete to indicate a statement was closed
    pub(super) async fn wait_for_close_complete(&mut self, mut count: usize) -> Result<(), Error> {
        // we need to wait for the [CloseComplete] to be returned from the server
        while count > 0 {
            match self.inner.stream.recv().await? {
                message if message.format == BackendMessageFormat::PortalSuspended => {
                    // there was an open portal
                    // this can happen if the last time a statement was used it was not fully executed
                }

                message if message.format == BackendMessageFormat::CloseComplete => {
                    // successfully closed the statement (and freed up the server resources)
                    count -= 1;
                }

                message => {
                    return Err(err_protocol!(
                        "expecting PortalSuspended or CloseComplete but received {:?}",
                        message.format
                    ));
                }
            }
        }

        Ok(())
    }

    #[inline(always)]
    pub(crate) fn write_sync(&mut self) {
        self.inner
            .stream
            .write_msg(message::Sync)
            .expect("BUG: Sync should not be too big for protocol");

        // all SYNC messages will return a ReadyForQuery
        self.inner.pending_ready_for_query_count += 1;
        self.inner.pending_sync = false;
    }

    /// The parameter OIDs Parse names for these arguments, looked up now if need be. `None` if
    /// one is unspecified (0): only the server's ParameterDescription then gives its type.
    async fn resolve_parameter_types(
        &mut self,
        arguments: &PgArguments,
    ) -> Result<Option<Vec<Oid>>, Error> {
        let mut oids = Vec::with_capacity(arguments.types.len());

        for ty in &arguments.types {
            let oid = self.resolve_type_id(&ty.0).await?;

            if oid == Oid(0) {
                return Ok(None);
            }

            oids.push(oid);
        }

        Ok(Some(oids))
    }

    /// Whether a column of this type decodes without a lookup, which is a query of its own.
    fn knows_type(&self, oid: Oid) -> bool {
        PgTypeInfo::try_from_oid(oid).is_some() || self.inner.cache_type_info.contains_key(&oid)
    }

    async fn get_or_prepare<'a>(
        &mut self,
        sql: &str,
        parameters: &[PgTypeInfo],
        persistent: bool,
        // optional metadata that was provided by the user, this means they are reusing
        // a statement object
        metadata: Option<Arc<PgStatementMetadata>>,
        bind_follows: bool,
    ) -> Result<(StatementId, Arc<PgStatementMetadata>), Error> {
        // With `unnamed_statements`, nothing is named and nothing enters the cache.
        let persistent = persistent && !self.inner.unnamed_statements;

        if let Some(statement) = self.inner.cache_statement.get_mut(sql) {
            return Ok((*statement).clone());
        }

        let statement = prepare(self, sql, parameters, metadata, persistent, bind_follows).await?;

        if persistent && self.inner.cache_statement.is_enabled() {
            if let Some((id, _)) = self.inner.cache_statement.insert(sql, statement.clone()) {
                self.inner.stream.write_msg(Close::Statement(id))?;
                self.write_sync();

                self.inner.stream.flush().await?;

                self.wait_for_close_complete(1).await?;
                self.recv_ready_for_query().await?;
            }
        }

        Ok(statement)
    }

    pub(crate) async fn run<'e, 'c: 'e, 'q: 'e>(
        &'c mut self,
        query: &'q str,
        arguments: Option<PgArguments>,
        persistent: bool,
        metadata_opt: Option<Arc<PgStatementMetadata>>,
    ) -> Result<impl Stream<Item = Result<Either<PgQueryResult, PgRow>, Error>> + 'e, Error> {
        let mut logger = QueryLogger::new(query, self.inner.log_settings.clone());

        // before we continue, wait until we are "ready" to accept more queries
        self.wait_until_ready().await?;

        let mut metadata: Arc<PgStatementMetadata>;
        let mut one_flight = false;

        let format = if let Some(mut arguments) = arguments {
            // Check this before we write anything to the stream.
            //
            // Note: Postgres actually interprets this value as unsigned,
            // making the max number of parameters 65535, not 32767
            // https://github.com/launchbadge/sqlx/issues/3464
            // https://www.postgresql.org/docs/current/limits.html
            let num_params = u16::try_from(arguments.len()).map_err(|_| {
                err_protocol!(
                    "PgConnection::run(): too many arguments for query: {}",
                    arguments.len()
                )
            })?;

            // with unnamed statements, Bind follows Parse in the same sequence
            let bind_follows = self.inner.unnamed_statements;

            if bind_follows {
                // type lookups are queries of their own: run them before Parse, not after
                arguments.resolve_type_holes(self).await?;
            }

            // one flight: Parse, Bind, Describe, Execute and Sync leave in one write, with the
            // parameter types taken from the arguments instead of a Describe of the statement
            let param_types = if bind_follows {
                self.resolve_parameter_types(&arguments).await?
            } else {
                None
            };
            one_flight = param_types.is_some();

            let statement = if let Some(param_types) = param_types {
                // the parameter types a Describe would report are the ones Parse names
                let parameters = if arguments.has_patches() {
                    self.handle_parameter_description(ParameterDescription {
                        types: param_types.iter().copied().collect(),
                    })
                    .await?
                } else {
                    Vec::new()
                };

                // patch holes created during encoding
                arguments.apply_patches(self, &parameters).await?;

                self.wait_until_ready().await?;

                self.inner.stream.write_msg(Parse {
                    param_types: &param_types,
                    query,
                    statement: StatementId::UNNAMED,
                })?;

                // the portal's RowDescription replaces this before the first row
                metadata = metadata_opt.unwrap_or_default();

                StatementId::UNNAMED
            } else {
                // prepare the statement if this our first time executing it
                // always return the statement ID here
                let (statement, metadata_) = self
                    .get_or_prepare(
                        query,
                        &arguments.types,
                        persistent,
                        metadata_opt,
                        bind_follows,
                    )
                    .await?;

                metadata = metadata_;

                // patch holes created during encoding
                arguments.apply_patches(self, &metadata.parameters).await?;

                if bind_follows {
                    // a Sync since Parse may have moved us to another server connection
                    if !self.inner.pending_sync {
                        return Err(err_protocol!(
                            "unnamed statement was synced before its Bind: {query:?}"
                        ));
                    }
                } else {
                    // consume messages till `ReadyForQuery` before bind and execute
                    self.wait_until_ready().await?;
                }

                statement
            };

            // bind to attach the arguments to the statement and create a portal
            self.inner.stream.write_msg(Bind {
                portal: PortalId::UNNAMED,
                statement,
                formats: &[PgValueFormat::Binary],
                num_params,
                params: &arguments.buffer,
                result_formats: &[PgValueFormat::Binary],
            })?;

            if one_flight {
                // the portal's RowDescription comes back ahead of its rows, in the same reply
                self.inner
                    .stream
                    .write_msg(message::Describe::Portal(PortalId::UNNAMED))?;
            }

            // executes the portal up to the passed limit
            // the protocol-level limit acts nearly identically to the `LIMIT` in SQL
            self.inner.stream.write_msg(message::Execute {
                portal: PortalId::UNNAMED,
                // Non-zero limits cause query plan pessimization by disabling parallel workers:
                // https://github.com/launchbadge/sqlx/issues/3673
                limit: 0,
            })?;
            // From https://www.postgresql.org/docs/current/protocol-flow.html:
            //
            // "An unnamed portal is destroyed at the end of the transaction, or as
            // soon as the next Bind statement specifying the unnamed portal as
            // destination is issued. (Note that a simple Query message also
            // destroys the unnamed portal."

            // we ask the database server to close the unnamed portal and free the associated resources
            // earlier - after the execution of the current query.
            self.inner
                .stream
                .write_msg(Close::Portal(PortalId::UNNAMED))?;

            // finally, [Sync] asks postgres to process the messages that we sent and respond with
            // a [ReadyForQuery] message when it's completely done. Theoretically, we could send
            // dozens of queries before a [Sync] and postgres can handle that. Execution on the server
            // is still serial but it would reduce round-trips. Some kind of builder pattern that is
            // termed batching might suit this.
            self.write_sync();

            // prepared statements are binary
            PgValueFormat::Binary
        } else {
            // Query will trigger a ReadyForQuery
            self.inner.stream.write_msg(Query(query))?;
            self.inner.pending_ready_for_query_count += 1;

            // metadata starts out as "nothing"
            metadata = Arc::new(PgStatementMetadata::default());

            // and unprepared statements are text
            PgValueFormat::Text
        };

        self.inner.stream.flush().await?;

        Ok(try_stream! {
            // the rest of a one-flight reply, read ahead to its end (see RowDescription)
            let mut held = VecDeque::new();
            let mut reply_read = false;

            loop {
                let message = match held.pop_front() {
                    Some(message) => message,
                    // its ReadyForQuery was handled when the reply was read ahead
                    None if reply_read => break,
                    None => self.inner.stream.recv().await?,
                };

                match message.format {
                    BackendMessageFormat::BindComplete
                    | BackendMessageFormat::ParseComplete
                    | BackendMessageFormat::ParameterDescription
                    | BackendMessageFormat::NoData
                    // unnamed portal has been closed
                    | BackendMessageFormat::CloseComplete
                    => {
                        // harmless messages to ignore
                    }

                    // "Execute phase is always terminated by the appearance of
                    // exactly one of these messages: CommandComplete,
                    // EmptyQueryResponse (if the portal was created from an
                    // empty query string), ErrorResponse, or PortalSuspended"
                    BackendMessageFormat::CommandComplete => {
                        // a SQL command completed normally
                        let cc: CommandComplete = message.decode()?;

                        let rows_affected = cc.rows_affected();
                        logger.increase_rows_affected(rows_affected);
                        r#yield!(Either::Left(PgQueryResult {
                            rows_affected,
                        }));
                    }

                    BackendMessageFormat::EmptyQueryResponse => {
                        // empty query string passed to an unprepared execute
                    }

                    // Message::ErrorResponse is handled in self.stream.recv()

                    // incomplete query execution has finished
                    BackendMessageFormat::PortalSuspended => {}

                    BackendMessageFormat::RowDescription => {
                        let desc: RowDescription = message.decode()?;

                        // a result type this connection has not seen needs a lookup, a query of
                        // its own, which can only run after this reply: read the reply to its
                        // end first and hold its rows until the types are known
                        let fetch = one_flight
                            && !desc
                                .fields
                                .iter()
                                .all(|field| self.knows_type(field.data_type_id));

                        if fetch {
                            loop {
                                let message = self.inner.stream.recv().await?;

                                if message.format == BackendMessageFormat::ReadyForQuery {
                                    self.handle_ready_for_query(message)?;
                                    break;
                                }

                                held.push_back(message);
                            }

                            reply_read = true;
                        }

                        // indicates that a *new* set of rows are about to be returned
                        let (columns, column_names) = self
                            .handle_row_description(Some(desc), fetch)
                            .await?;

                        metadata = Arc::new(PgStatementMetadata {
                            column_names: Arc::new(column_names),
                            columns,
                            parameters: Vec::default(),
                        });
                    }

                    BackendMessageFormat::DataRow => {
                        logger.increment_rows_returned();

                        // one of the set of rows returned by a SELECT, FETCH, etc query
                        let data: DataRow = message.decode()?;
                        let row = PgRow {
                            data,
                            format,
                            metadata: Arc::clone(&metadata),
                        };

                        r#yield!(Either::Right(row));
                    }

                    BackendMessageFormat::ReadyForQuery => {
                        // processing of the query string is complete
                        self.handle_ready_for_query(message)?;
                        break;
                    }

                    _ => {
                        return Err(err_protocol!(
                            "execute: unexpected message: {:?}",
                            message.format
                        ));
                    }
                }
            }

            Ok(())
        })
    }
}

impl<'c> Executor<'c> for &'c mut PgConnection {
    type Database = Postgres;

    fn fetch_many<'e, 'q, E>(
        self,
        mut query: E,
    ) -> BoxStream<'e, Result<Either<PgQueryResult, PgRow>, Error>>
    where
        'c: 'e,
        E: Execute<'q, Self::Database>,
        'q: 'e,
        E: 'q,
    {
        let sql = query.sql();
        // False positive: https://github.com/rust-lang/rust-clippy/issues/12560
        #[allow(clippy::map_clone)]
        let metadata = query.statement().map(|s| Arc::clone(&s.metadata));
        let arguments = query.take_arguments().map_err(Error::Encode);
        let persistent = query.persistent();

        Box::pin(try_stream! {
            let arguments = arguments?;
            let mut s = pin!(self.run(sql, arguments, persistent, metadata).await?);

            while let Some(v) = s.try_next().await? {
                r#yield!(v);
            }

            Ok(())
        })
    }

    fn fetch_optional<'e, 'q, E>(self, mut query: E) -> BoxFuture<'e, Result<Option<PgRow>, Error>>
    where
        'c: 'e,
        E: Execute<'q, Self::Database>,
        'q: 'e,
        E: 'q,
    {
        let sql = query.sql();
        // False positive: https://github.com/rust-lang/rust-clippy/issues/12560
        #[allow(clippy::map_clone)]
        let metadata = query.statement().map(|s| Arc::clone(&s.metadata));
        let arguments = query.take_arguments().map_err(Error::Encode);
        let persistent = query.persistent();

        Box::pin(async move {
            let arguments = arguments?;
            let mut s = pin!(self.run(sql, arguments, persistent, metadata).await?);

            // With deferred constraints we need to check all responses as we
            // could get a OK response (with uncommitted data), only to get an
            // error response after (when the deferred constraint is actually
            // checked).
            let mut ret = None;
            while let Some(result) = s.try_next().await? {
                match result {
                    Either::Right(r) if ret.is_none() => ret = Some(r),
                    _ => {}
                }
            }
            Ok(ret)
        })
    }

    fn prepare_with<'e, 'q: 'e>(
        self,
        sql: &'q str,
        parameters: &'e [PgTypeInfo],
    ) -> BoxFuture<'e, Result<PgStatement<'q>, Error>>
    where
        'c: 'e,
    {
        Box::pin(async move {
            self.wait_until_ready().await?;

            let (_, metadata) = self
                .get_or_prepare(sql, parameters, true, None, false)
                .await?;

            Ok(PgStatement {
                sql: Cow::Borrowed(sql),
                metadata,
            })
        })
    }

    fn describe<'e, 'q: 'e>(
        self,
        sql: &'q str,
    ) -> BoxFuture<'e, Result<Describe<Self::Database>, Error>>
    where
        'c: 'e,
    {
        Box::pin(async move {
            self.wait_until_ready().await?;

            let (stmt_id, metadata) = self.get_or_prepare(sql, &[], true, None, false).await?;

            let nullable = self.get_nullable_for_columns(stmt_id, &metadata).await?;

            Ok(Describe {
                columns: metadata.columns.clone(),
                nullable,
                parameters: Some(Either::Left(metadata.parameters.clone())),
            })
        })
    }
}
