//! The engine-agnostic host-function ABI.
//!
//! A host function (the server's and the game mod's, e.g. `net`, `ui`,
//! `input`, `db`) is written once, against plain Rust types, and runs under
//! either engine. The engine's bridge turns its native call arguments into a
//! list of [`SVal`] and turns the result back; this module is the middle: the
//! value type and the [`FromScript`]/[`IntoScript`] conversions that let a
//! closure take and return ordinary Rust types.
//!
//! Data crosses as JSON (as it already does between scripts, sides and the
//! host), so an [`SVal`] is either a [`Json`] value or a [`Callback`] (a
//! function handle). Functions are only ever whole arguments or whole return
//! values, never nested inside data.

use std::fmt;
use std::rc::Rc;

use crate::Json;

/// A value crossing between the host and a script, independent of the engine.
#[derive(Clone)]
pub enum SVal {
    /// Plain data. JSON's null is the script's nil.
    Json(Json),
    /// A function the script passed in, or one the host hands back.
    Function(Callback),
}

/// A function handle that the host can call with JSON arguments and that
/// yields a JSON result. For a script-provided function the engine wraps the
/// native closure; for a host-provided one the engine exposes this to the
/// script. Single-threaded, like the VM it belongs to.
#[derive(Clone)]
pub struct Callback(Rc<dyn Fn(&[Json]) -> Result<Json, String>>);

impl Callback {
    /// Wraps a Rust closure as a callback (a host-provided function).
    pub fn new(f: impl Fn(&[Json]) -> Result<Json, String> + 'static) -> Callback {
        Callback(Rc::new(f))
    }

    /// Calls it with `args`.
    pub fn call(&self, args: &[Json]) -> Result<Json, String> {
        (self.0)(args)
    }
}

impl fmt::Debug for Callback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<callback>")
    }
}

impl fmt::Debug for SVal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SVal::Json(j) => write!(f, "{j}"),
            SVal::Function(c) => fmt::Debug::fmt(c, f),
        }
    }
}

impl SVal {
    /// A plain data value.
    pub fn json(j: impl Into<Json>) -> SVal {
        SVal::Json(j.into())
    }

    /// The value as JSON; an error if it is a function.
    pub fn into_json(self) -> Result<Json, String> {
        match self {
            SVal::Json(j) => Ok(j),
            SVal::Function(_) => Err("a function was given where a value was expected".into()),
        }
    }
}

impl From<Json> for SVal {
    fn from(j: Json) -> SVal {
        SVal::Json(j)
    }
}

impl From<Callback> for SVal {
    fn from(c: Callback) -> SVal {
        SVal::Function(c)
    }
}

/// A cursor over a call's arguments. Reading past the end yields nil, so a
/// missing argument is an absent one (as in Lua and JS).
pub struct Args<'a> {
    vals: &'a [SVal],
    at: usize,
}

impl<'a> Args<'a> {
    pub fn new(vals: &'a [SVal]) -> Args<'a> {
        Args { vals, at: 0 }
    }

    /// The next argument, or nil past the end.
    pub fn take(&mut self) -> SVal {
        let v = self.vals.get(self.at).cloned().unwrap_or(SVal::Json(Json::Null));
        self.at += 1;
        v
    }

    /// Whether the next argument is nil or absent (without consuming it).
    pub fn peek_nil(&self) -> bool {
        matches!(self.vals.get(self.at), None | Some(SVal::Json(Json::Null)))
    }

    /// Everything not yet taken, as data.
    pub fn rest(&mut self) -> Result<Vec<Json>, String> {
        let out = self.vals[self.at.min(self.vals.len())..]
            .iter()
            .cloned()
            .map(SVal::into_json)
            .collect();
        self.at = self.vals.len();
        out
    }
}

/// A Rust type built from a call's arguments.
pub trait FromScript: Sized {
    fn from_script(args: &mut Args) -> Result<Self, String>;
}

/// A Rust type returned to a script as zero or more values.
pub trait IntoScript {
    fn into_script(self) -> Result<Vec<SVal>, String>;
}

// --- FromScript -----------------------------------------------------------

impl FromScript for SVal {
    fn from_script(args: &mut Args) -> Result<Self, String> {
        Ok(args.take())
    }
}

impl FromScript for Json {
    fn from_script(args: &mut Args) -> Result<Self, String> {
        args.take().into_json()
    }
}

impl FromScript for Callback {
    fn from_script(args: &mut Args) -> Result<Self, String> {
        match args.take() {
            SVal::Function(c) => Ok(c),
            SVal::Json(_) => Err("a function was expected".into()),
        }
    }
}

impl FromScript for () {
    fn from_script(_: &mut Args) -> Result<Self, String> {
        Ok(())
    }
}

impl FromScript for bool {
    fn from_script(args: &mut Args) -> Result<Self, String> {
        // Script truthiness: only nil and false are false.
        Ok(!matches!(args.take().into_json()?, Json::Null | Json::Bool(false)))
    }
}

/// A number argument, with the coercions a script expects (a numeric string
/// counts as a number).
fn as_f64(args: &mut Args) -> Result<f64, String> {
    match args.take().into_json()? {
        Json::Number(n) => n.as_f64().ok_or_else(|| "number out of range".to_string()),
        Json::String(s) => s.trim().parse::<f64>().map_err(|_| format!("`{s}` is not a number")),
        other => Err(format!("a number was expected, got {other}")),
    }
}

macro_rules! from_script_int {
    ($($t:ty),*) => {$(
        impl FromScript for $t {
            fn from_script(args: &mut Args) -> Result<Self, String> {
                let n = as_f64(args)?;
                if n.fract() != 0.0 || n < <$t>::MIN as f64 || n > <$t>::MAX as f64 {
                    return Err(concat!("a whole ", stringify!($t), " was expected").into());
                }
                Ok(n as $t)
            }
        }
    )*};
}
from_script_int!(i8, u8, i16, u16, i32, u32, i64, u64, isize, usize);

impl FromScript for f64 {
    fn from_script(args: &mut Args) -> Result<Self, String> {
        as_f64(args)
    }
}

impl FromScript for f32 {
    fn from_script(args: &mut Args) -> Result<Self, String> {
        Ok(as_f64(args)? as f32)
    }
}

impl FromScript for String {
    fn from_script(args: &mut Args) -> Result<Self, String> {
        match args.take().into_json()? {
            Json::String(s) => Ok(s),
            // A number coerces to its text, as Lua does.
            Json::Number(n) => Ok(n.to_string()),
            other => Err(format!("a string was expected, got {other}")),
        }
    }
}

impl<T: FromScript> FromScript for Option<T> {
    fn from_script(args: &mut Args) -> Result<Self, String> {
        if args.peek_nil() {
            args.take();
            return Ok(None);
        }
        Ok(Some(T::from_script(args)?))
    }
}

impl<T: FromScript> FromScript for Vec<T> {
    fn from_script(args: &mut Args) -> Result<Self, String> {
        match args.take().into_json()? {
            Json::Array(items) => items
                .into_iter()
                .map(|j| T::from_script(&mut Args::new(&[SVal::Json(j)])))
                .collect(),
            other => Err(format!("a list was expected, got {other}")),
        }
    }
}

macro_rules! from_script_tuple {
    ($($t:ident),+) => {
        impl<$($t: FromScript),+> FromScript for ($($t,)+) {
            fn from_script(args: &mut Args) -> Result<Self, String> {
                Ok(($($t::from_script(args)?,)+))
            }
        }
    };
}
from_script_tuple!(A);
from_script_tuple!(A, B);
from_script_tuple!(A, B, C);
from_script_tuple!(A, B, C, D);
from_script_tuple!(A, B, C, D, E);
from_script_tuple!(A, B, C, D, E, F);

/// A variadic tail: every remaining argument, as data.
#[derive(Debug, Clone, Default)]
pub struct Rest(pub Vec<Json>);

impl FromScript for Rest {
    fn from_script(args: &mut Args) -> Result<Self, String> {
        Ok(Rest(args.rest()?))
    }
}

// --- IntoScript ------------------------------------------------------------

impl IntoScript for () {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        Ok(Vec::new())
    }
}

impl IntoScript for SVal {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        Ok(vec![self])
    }
}

impl IntoScript for Json {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        Ok(vec![SVal::Json(self)])
    }
}

impl IntoScript for Callback {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        Ok(vec![SVal::Function(self)])
    }
}

impl IntoScript for bool {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        Ok(vec![SVal::Json(Json::Bool(self))])
    }
}

impl IntoScript for String {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        Ok(vec![SVal::Json(Json::String(self))])
    }
}

impl IntoScript for &str {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        Ok(vec![SVal::Json(Json::String(self.to_owned()))])
    }
}

/// A finite number as JSON, or null for NaN/±∞ (JSON has no such values).
fn num(n: f64) -> SVal {
    SVal::Json(serde_json::Number::from_f64(n).map(Json::Number).unwrap_or(Json::Null))
}

macro_rules! into_script_int {
    ($($t:ty),*) => {$(
        impl IntoScript for $t {
            fn into_script(self) -> Result<Vec<SVal>, String> {
                Ok(vec![SVal::Json(Json::from(self))])
            }
        }
    )*};
}
into_script_int!(i8, u8, i16, u16, i32, u32, i64, u64, isize, usize);

impl IntoScript for f64 {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        Ok(vec![num(self)])
    }
}

impl IntoScript for f32 {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        Ok(vec![num(self as f64)])
    }
}

impl<T: IntoScript> IntoScript for Option<T> {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        match self {
            None => Ok(vec![SVal::Json(Json::Null)]),
            Some(t) => t.into_script(),
        }
    }
}

impl<T: IntoScript> IntoScript for Vec<T> {
    fn into_script(self) -> Result<Vec<SVal>, String> {
        let mut out = Vec::with_capacity(self.len());
        for t in self {
            for s in t.into_script()? {
                out.push(s.into_json()?);
            }
        }
        Ok(vec![SVal::Json(Json::Array(out))])
    }
}

macro_rules! into_script_tuple {
    ($($t:ident),+) => {
        impl<$($t: IntoScript),+> IntoScript for ($($t,)+) {
            #[allow(non_snake_case)]
            fn into_script(self) -> Result<Vec<SVal>, String> {
                let ($($t,)+) = self;
                let mut out = Vec::new();
                $(out.extend($t.into_script()?);)+
                Ok(out)
            }
        }
    };
}
into_script_tuple!(A);
into_script_tuple!(A, B);
into_script_tuple!(A, B, C);
into_script_tuple!(A, B, C, D);
into_script_tuple!(A, B, C, D, E);
into_script_tuple!(A, B, C, D, E, F);
