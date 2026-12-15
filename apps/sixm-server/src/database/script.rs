fn arg(v: Value) -> DatabaseResult<SqlValue> {
    Ok(match v {
        Value::Integer(i) => SqlValue::Integer(i as i64),
        Value::Number(n) if n.is_finite() => SqlValue::Real(n),
        Value::Boolean(b) => SqlValue::Integer(b as i64),
        Value::String(s) => SqlValue::Text(s.to_str().map_err(|_| "expected UTF-8")?.to_string()),
        Value::LightUserData(p) if p.0.is_null() => SqlValue::Null,
        _ => return Err("unsupported parameter".into()),
    })
}
fn query(
    kind: &str,
    sql: String,
    values: Option<Table>,
    settings: &Settings,
) -> DatabaseResult<Query> {
    if sql.len() > settings.sql || sql.contains('\0') {
        return Err("SQL too long or includes NUL".into());
    }
    let mut params = BTreeMap::new();
    let mut bytes = settings.bytes;
    if let Some(table) = values {
        for entry in table.pairs::<Value, Value>() {
            if params.len() >= settings.values {
                return Err("too many parameters".into());
            }
            let (k, v) = entry.map_err(|_| "bad parameter")?;
            let k = match k {
                Value::Integer(n) if n > 0 => n.to_string(),
                Value::Number(n) if n > 0. && n.fract() == 0. => n.to_string(),
                Value::String(s) => s
                    .to_str()
                    .map_err(|_| "bad key")?
                    .trim_start_matches(['@', ':'])
                    .to_string(),
                _ => return Err("bad parameter key".into()),
            };
            let v = arg(v)?;
            bytes = bytes
                .checked_sub(
                    k.len()
                        + match &v {
                            SqlValue::Text(s) => s.len(),
                            _ => 8,
                        },
                )
                .ok_or("parameters too large")?;
            if params.insert(k, v).is_some() {
                return Err("ambiguous parameter".into());
            }
        }
    }
    Ok(Query {
        mysql: false,
        kind: kind.into(),
        sql,
        params,
    })
}
fn value(lua: &mlua::Lua, v: SqlValue) -> mlua::Result<Value> {
    Ok(match v {
        SqlValue::Integer(i) if i.unsigned_abs() > (1 << 53) - 1 => {
            Value::String(lua.create_string(i.to_string())?)
        }
        SqlValue::Integer(i) => Value::Number(i as f64),
        SqlValue::Real(n) => Value::Number(n),
        SqlValue::Text(s) => Value::String(lua.create_string(s)?),
        _ => Value::NULL,
    })
}
fn render(lua: &mlua::Lua, a: Answer, mysql: bool) -> mlua::Result<Value> {
    let cell = |entry: Cell| match entry {
        Cell::Flag(flag) => Ok(Value::Boolean(flag)),
        Cell::Plain(SqlValue::Null) if mysql => Ok(Value::Nil),
        Cell::Plain(raw) => value(lua, raw),
    };
    let row = |r: Vec<(String, Cell)>| -> mlua::Result<Value> {
        let table = lua.create_table()?;
        for (k, v) in r {
            let field = cell(v)?;
            if !matches!(field, Value::Nil) {
                table.raw_set(k, field)?;
            }
        }
        Ok(Value::Table(table))
    };
    match a {
        Answer::Committed => Ok(Value::Boolean(true)),
        Answer::Rows(rows) => {
            let table = lua.create_table()?;
            for r in rows {
                table.raw_push(row(r)?)?
            }
            Ok(Value::Table(table))
        }
        Answer::One(Some(r)) => row(r),
        Answer::One(None) => Ok(Value::Nil),
        Answer::Count(i) => value(lua, SqlValue::Integer(i)),
        Answer::Scalar(v) => cell(v),
    }
}
fn transaction(input: Value, settings: &Settings) -> DatabaseResult<Vec<Query>> {
    let Value::Table(list) = input else {
        return Err("expected a transaction list".into());
    };
    let n = list.raw_len();
    if n == 0
        || n > settings.statements
        || list.clone().pairs::<Value, Value>().take(n + 1).count() != n
    {
        return Err("invalid or oversized transaction".into());
    }
    let mut out = Vec::new();
    let mut left = settings.bytes;
    for i in 1..=n {
        let item = list.raw_get::<Value>(i).map_err(|_| "bad statement")?;
        let (sql, args) = match item {
            Value::String(s) => (s.to_str().map_err(|_| "invalid SQL")?.to_string(), None),
            Value::Table(table) => {
                let sql = table
                    .raw_get::<Option<String>>("query")
                    .map_err(|_| "expected query")?
                    .or_else(|| table.raw_get(1).ok())
                    .ok_or("missing SQL")?;
                let args = table
                    .raw_get::<Option<Table>>("values")
                    .map_err(|_| "expected parameters")?
                    .or(table
                        .raw_get::<Option<Table>>(2)
                        .map_err(|_| "expected parameters")?);
                (sql, args)
            }
            _ => return Err("expected statement".into()),
        };
        let q = query("run", sql, args, settings)?;
        left = left
            .checked_sub(
                q.sql.len()
                    + q.params
                        .iter()
                        .map(|(k, v)| {
                            k.len()
                                + match v {
                                    SqlValue::Text(s) => s.len(),
                                    _ => 8,
                                }
                        })
                        .sum::<usize>(),
            )
            .ok_or("transaction too large")?;
        out.push(q);
    }
    Ok(out)
}
type Queue = Rc<
    RefCell<
        std::collections::VecDeque<(
            bool,
            bool,
            Function,
            mpsc::Receiver<DatabaseResult<Answer>>,
            Arc<Admission>,
        )>,
    >,
>;
type Staging = Rc<RefCell<Option<Vec<Ticket>>>>;
pub struct Session {
    lease: RefCell<Option<maintenance::Lease>>,
    live: Arc<AtomicBool>,
    queue: Queue,
    staging: Staging,
    lane: mpsc::Sender<Work>,
    pending: Arc<std::sync::atomic::AtomicUsize>,
}
impl Session {
    pub fn activate(&self) {
        for ticket in self.staging.borrow_mut().take().unwrap_or_default() {
            if self.lane.send(Work::Request(ticket)).is_err() {
                self.pending.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }
    pub fn stop(&self) {
        self.live.store(false, Ordering::Release);
        if let Some(unsent) = self.staging.borrow_mut().take() {
            self.pending.fetch_sub(unsent.len(), Ordering::AcqRel);
        }
        self.queue.borrow_mut().clear();
        self.lease.borrow_mut().take();
    }
    pub fn pump_until(&self, vm: &Vm, until: Instant) -> DatabaseResult<()> {
        for _ in 0..8 {
            if Instant::now() >= until {
                break;
            }
            if !self.pump(vm)? {
                break;
            }
        }
        Ok(())
    }
    fn pump(&self, vm: &Vm) -> DatabaseResult<bool> {
        let (batch, mysql, cb, result) = {
            let mut q = self.queue.borrow_mut();
            let Some((_, _, _, rx, _)) = q.front() else {
                return Ok(false);
            };
            let result = match rx.try_recv() {
                Ok(v) => v,
                Err(mpsc::TryRecvError::Empty) => return Ok(false),
                Err(_) => Err("database worker gone".into()),
            };
            let (batch, mysql, cb, _, _) = q.pop_front().unwrap();
            (batch, mysql, cb, result)
        };
        vm.guarded(|| {
            match result.and_then(|a| {
                render(vm.lua(), a, mysql).map_err(|_| {
                    if mysql {
                        eprintln!("database {}: answer exceeds VM memory", vm.name());
                    }
                    String::from("answer exceeds VM memory")
                })
            }) {
                Ok(v) => cb.call::<()>((v, Value::Nil)),
                Err(e) => cb.call::<()>((
                    if batch {
                        Value::Boolean(false)
                    } else {
                        Value::Nil
                    },
                    e,
                )),
            }
        })?;
        Ok(true)
    }
}
impl Drop for Session {
    fn drop(&mut self) {
        self.stop()
    }
}
impl Engine {
    pub fn bind(&self, vm: &Vm) -> DatabaseResult<Session> {
        let local = {
            // Used only at bind time on the host, never by the disk threads.
            let mut quotas = self
                .quotas
                .lock()
                .map_err(|_| "database quota unavailable")?;
            quotas.retain(|_, counter| counter.strong_count() != 0);
            let counter = quotas.entry(vm.name().to_owned()).or_default();
            let quota = counter.upgrade().unwrap_or_default();
            *counter = Arc::downgrade(&quota);
            quota
        };
        let file = self.settings.file(vm.name());
        let hash = file.as_ref().map_or(0, |key| owner::shard(key));
        let lease=file.as_ref().ok().map(|f|maintenance::Lease::take(&self.gates,f,vm.name())).transpose()?;
        let session = Session {
            lease: RefCell::new(lease),
            live: Arc::new(AtomicBool::new(true)),
            queue: Default::default(),
            staging: Rc::new(RefCell::new(Some(vec![]))),
            lane: self.tx[hash].clone(),
            pending: self.pending.clone(),
        };
        // The database API is Luau-only for now; a JS resource gets an inert
        // session (no `db` globals) until it is ported to the host ABI.
        if vm.engine() == sixm_script::Engine::Luau {
        vm.api("db")
            .raw_set("NULL", Value::NULL)
            .map_err(|e| e.to_string())?;
        for key in [
            "run",
            "insert",
            "scalar",
            "one",
            "all",
            "transaction",
            "mysql_run",
            "mysql_insert",
            "mysql_scalar",
            "mysql_one",
            "mysql_query",
            "mysql_prepare",
            "mysql_rawExecute",
            "mysql_transaction",
        ] {
            let kind = key.strip_prefix("mysql_").unwrap_or(key);
            let mysql = kind != key;
            let batch = kind == "transaction";
            let staging = session.staging.clone();
            let count = self.pending.clone();
            let global = self.admitted.clone();
            let local = local.clone();
            let writers = self.pending_writes.clone();
            let (tx, alive, queue, settings) = (
                session.lane.clone(),
                session.live.clone(),
                session.queue.clone(),
                self.settings.clone(),
            );
            let file = settings.file(vm.name());
            let owner = vm.name().to_owned();
            let closing = self.closing.clone();
            vm.function(
                "db",
                key,
                move |_, (input, args, cb): (Value, Value, Option<Function>)| {
                    let (args, cb) = match (args, cb) {
                        (Value::Function(f), None) => (None, f),
                        (Value::Table(table), Some(f)) => (Some(table), f),
                        (Value::Nil, Some(f)) => (None, f),
                        (_, Some(f)) => {
                            if mysql {
                                eprintln!("database {owner}: expected parameter table");
                            }
                            return f.call::<()>((
                                if batch {
                                    Value::Boolean(false)
                                } else {
                                    Value::Nil
                                },
                                "expected parameter table",
                            ));
                        }
                        _ => return Err(mlua::Error::runtime("database callback required")),
                    };
                    let submit = || -> DatabaseResult<_> {
                        if closing.load(Ordering::Acquire) || !alive.load(Ordering::Acquire) {
                            return Err("database requires a started resource".into());
                        }
                        if queue.borrow().len() >= settings.open.min(64) {
                            return Err("database busy".into());
                        }
                        let (reply, rx) = mpsc::channel();
                        let mut queries = if batch {
                            if args.is_some() {
                                return Err("put parameters in each statement".into());
                            }
                            transaction(input, &settings)?
                        } else {
                            let Value::String(sql) = input else {
                                return Err("expected SQL string".into());
                            };
                            vec![query(
                                kind,
                                sql.to_str().map_err(|_| "invalid SQL")?.to_string(),
                                args,
                                &settings,
                            )?]
                        };
                        for item in &mut queries {
                            item.mysql = mysql;
                        }
                        let file = file.clone()?;
                        if !reserve(&local, settings.open.min(64)) {
                            return Err("database busy".into());
                        }
                        if !reserve(&global, 128) {
                            local.fetch_sub(1, Ordering::AcqRel);
                            return Err("database queue full".into());
                        }
                        let admission = Arc::new(Admission {
                            global: global.clone(),
                            local: local.clone(),
                        });
                        let write = (!matches!(kind, "all" | "one" | "scalar")).then(|| {
                            writers.fetch_add(1, Ordering::AcqRel);
                            WriteCount(writers.clone())
                        });
                        let ticket = Ticket {
                            _admission: Some(admission.clone()),
                            _write: write,
                            owner: owner.clone(),
                            transaction: batch,
                            at: Instant::now(),
                            file,
                            queries,
                            reply,
                        };
                        count.fetch_add(1, Ordering::AcqRel);
                        if let Some(list) = staging.borrow_mut().as_mut() {
                            list.push(ticket)
                        } else if tx.send(Work::Request(ticket)).is_err() {
                            count.fetch_sub(1, Ordering::AcqRel);
                            return Err("database worker stopped".into());
                        }
                        Ok((rx, admission))
                    };
                    match submit() {
                        Ok((rx, admission)) => {
                            queue
                                .borrow_mut()
                                .push_back((batch, mysql, cb, rx, admission));
                            Ok(())
                        }
                        Err(e) => {
                            if mysql {
                                eprintln!("database {owner}: {e}");
                            }
                            cb.call::<()>((
                                if batch {
                                    Value::Boolean(false)
                                } else {
                                    Value::Nil
                                },
                                e,
                            ))
                        }
                    }
                },
            )?;
        }
        vm.database_budget()?;
        vm.load("db-await", include_str!("../database.luau"))?;
        }
        Ok(session)
    }
}
