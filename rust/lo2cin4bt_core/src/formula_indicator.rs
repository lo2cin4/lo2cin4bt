//! Bounded, causal formulas over OHLCV frames or named PIT decision series.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::computed_fields::{
    field, indicators, nan_history, ComputedFieldError, NumericHistory, StoredField,
};

pub(crate) const MAX_EXPRESSION_BYTES: usize = 4096;
const MAX_DEPTH: usize = 32;
const MAX_NODES: usize = 256;
const MAX_WINDOW: usize = 10_000;
const SERIES: [&str; 5] = ["open", "high", "low", "close", "volume"];

#[derive(Debug)]
enum Expr {
    Number(f64),
    Name(String),
    Unary(Op, Box<Expr>),
    Binary(Op, Box<Expr>, Box<Expr>),
    Call(Function, Vec<Expr>, Option<Box<Expr>>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Or,
    And,
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    Add,
    Sub,
    Mul,
    Div,
    Not,
}

impl Op {
    fn precedence(self) -> u8 {
        match self {
            Self::Or => 1,
            Self::And => 2,
            Self::Eq | Self::Ne | Self::Gt | Self::Ge | Self::Lt | Self::Le => 3,
            Self::Add | Self::Sub => 4,
            Self::Mul | Self::Div => 5,
            Self::Not => 0,
        }
    }

    fn apply(self, a: f64, b: f64) -> f64 {
        if !a.is_finite() || !b.is_finite() {
            return f64::NAN;
        }
        finite(match self {
            Self::Or => flag(a != 0.0 || b != 0.0),
            Self::And => flag(a != 0.0 && b != 0.0),
            Self::Eq => flag(a == b),
            Self::Ne => flag(a != b),
            Self::Gt => flag(a > b),
            Self::Ge => flag(a >= b),
            Self::Lt => flag(a < b),
            Self::Le => flag(a <= b),
            Self::Add => a + b,
            Self::Sub => a - b,
            Self::Mul => a * b,
            Self::Div => a / b,
            Self::Not => flag(b == 0.0),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Function {
    Sma,
    Ema,
    Wma,
    Std,
    Atr,
    Tr,
    Zscore,
    Rsi,
    Roc,
    Mom,
    PctChange,
    RollingMax,
    RollingMin,
    RollingSum,
    Shift,
    Diff,
    Abs,
    Log,
    Sqrt,
    Max,
    Min,
    Clip,
    If,
    CrossAbove,
    CrossBelow,
}

impl Function {
    fn lookup(name: &str) -> Option<(Self, usize, bool)> {
        use Function::*;
        Some(match name {
            "sma" => (Sma, 2, true),
            "ema" => (Ema, 2, true),
            "wma" => (Wma, 2, true),
            "std" => (Std, 2, true),
            "atr" => (Atr, 1, true),
            "tr" => (Tr, 0, false),
            "zscore" => (Zscore, 2, true),
            "rsi" => (Rsi, 2, true),
            "roc" => (Roc, 2, true),
            "mom" => (Mom, 2, true),
            "pct_change" => (PctChange, 2, true),
            "rolling_max" => (RollingMax, 2, true),
            "rolling_min" => (RollingMin, 2, true),
            "rolling_sum" => (RollingSum, 2, true),
            "shift" | "lag" => (Shift, 2, true),
            "diff" => (Diff, 2, true),
            "abs" => (Abs, 1, false),
            "log" => (Log, 1, false),
            "sqrt" => (Sqrt, 1, false),
            "max" => (Max, 2, false),
            "min" => (Min, 2, false),
            "clip" => (Clip, 3, false),
            "if" => (If, 3, false),
            "cross_above" => (CrossAbove, 2, false),
            "cross_below" => (CrossBelow, 2, false),
            _ => return None,
        })
    }
}

#[derive(Debug, PartialEq)]
enum Token<'a> {
    Number(f64),
    Name(&'a str),
    Op(Op),
    Open,
    Close,
    Comma,
    End,
}

struct Parser<'a> {
    rest: &'a str,
    current: Token<'a>,
    nodes: usize,
}

impl<'a> Parser<'a> {
    fn next(&mut self) -> Result<Token<'a>, String> {
        self.rest = self.rest.trim_start();
        let Some(&first) = self.rest.as_bytes().first() else {
            return Ok(Token::End);
        };
        let rest = self.rest;
        if first.is_ascii_alphabetic() || first == b'_' {
            let n = rest
                .bytes()
                .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
                .count();
            self.rest = &rest[n..];
            return Ok(match &rest[..n] {
                "and" => Token::Op(Op::And),
                "or" => Token::Op(Op::Or),
                "not" => Token::Op(Op::Not),
                name => Token::Name(name),
            });
        }
        if first.is_ascii_digit() || first == b'.' {
            let mut n = rest
                .bytes()
                .take_while(|b| b.is_ascii_digit() || *b == b'.')
                .count();
            if matches!(rest.as_bytes().get(n), Some(b'e' | b'E')) {
                n += 1;
                n += usize::from(matches!(rest.as_bytes().get(n), Some(b'+' | b'-')));
                n += rest[n..].bytes().take_while(u8::is_ascii_digit).count();
            }
            self.rest = &rest[n..];
            let value = rest[..n]
                .parse::<f64>()
                .map_err(|_| "invalid numeric literal")?;
            if !value.is_finite() {
                return Err("numeric literal must be finite".into());
            }
            return Ok(Token::Number(value));
        }
        for (symbol, op) in [
            ("&&", Op::And),
            ("||", Op::Or),
            ("==", Op::Eq),
            ("!=", Op::Ne),
            (">=", Op::Ge),
            ("<=", Op::Le),
            (">", Op::Gt),
            ("<", Op::Lt),
            ("+", Op::Add),
            ("-", Op::Sub),
            ("*", Op::Mul),
            ("/", Op::Div),
            ("!", Op::Not),
        ] {
            if let Some(tail) = rest.strip_prefix(symbol) {
                self.rest = tail;
                return Ok(Token::Op(op));
            }
        }
        self.rest = &rest[1..];
        match first {
            b'(' => Ok(Token::Open),
            b')' => Ok(Token::Close),
            b',' => Ok(Token::Comma),
            _ => Err("unexpected character in expression".into()),
        }
    }

    fn take(&mut self) -> Result<Token<'a>, String> {
        let next = self.next()?;
        Ok(std::mem::replace(&mut self.current, next))
    }

    fn close(&mut self) -> Result<(), String> {
        if self.take()? != Token::Close {
            return Err("expected closing parenthesis".into());
        }
        Ok(())
    }

    fn expression(&mut self, precedence: u8, depth: usize) -> Result<Expr, String> {
        self.nodes += 1;
        if depth > MAX_DEPTH || self.nodes > MAX_NODES {
            return Err("formula exceeds expression depth or node limit".into());
        }
        let mut left = match self.take()? {
            Token::Number(value) => Expr::Number(value),
            Token::Name(name) if self.current == Token::Open => self.call(name, depth)?,
            Token::Name(name) => Expr::Name(name.to_owned()),
            Token::Open => {
                let expression = self.expression(1, depth + 1)?;
                self.close()?;
                expression
            }
            Token::Op(op @ (Op::Not | Op::Sub)) => {
                Expr::Unary(op, Box::new(self.expression(6, depth + 1)?))
            }
            token => return Err(format!("expected an expression, found {token:?}")),
        };
        while let Token::Op(op) = self.current {
            if op.precedence() < precedence {
                break;
            }
            self.take()?;
            let right = self.expression(op.precedence() + 1, depth + 1)?;
            left = Expr::Binary(op, Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn call(&mut self, name: &str, depth: usize) -> Result<Expr, String> {
        let (function, arity, window) = Function::lookup(&name.to_ascii_lowercase())
            .ok_or_else(|| format!("unknown formula function: {name}"))?;
        self.take()?;
        let mut arguments = Vec::with_capacity(arity);
        if self.current != Token::Close {
            loop {
                arguments.push(self.expression(1, depth + 1)?);
                if self.current != Token::Comma {
                    break;
                }
                self.take()?;
            }
        }
        self.close()?;
        if arguments.len() != arity {
            return Err(format!("{name} requires {arity} arguments"));
        }
        let period = window.then(|| Box::new(arguments.pop().expect("window argument")));
        Ok(Expr::Call(function, arguments, period))
    }
}

fn parse(expression: &str) -> Result<Expr, String> {
    if expression.len() > MAX_EXPRESSION_BYTES || !expression.is_ascii() {
        return Err("formula must be ASCII and at most 4096 bytes".into());
    }
    let mut parser = Parser {
        rest: expression,
        current: Token::End,
        nodes: 0,
    };
    parser.take()?;
    let expr = parser.expression(1, 1)?;
    if parser.current != Token::End {
        return Err("unexpected token after formula expression".into());
    }
    Ok(expr)
}

fn constant(expr: &Expr) -> Option<f64> {
    match expr {
        Expr::Number(value) => Some(*value),
        Expr::Unary(Op::Sub, child) => Some(-constant(child)?),
        Expr::Binary(op, left, right) => Some(op.apply(constant(left)?, constant(right)?)),
        _ => None,
    }
}

fn window_size(value: f64, function: Function) -> Result<usize, String> {
    let min = usize::from(function != Function::Shift);
    if value.fract() != 0.0 || !(min as f64..=MAX_WINDOW as f64).contains(&value) {
        return Err(format!(
            "{function:?} window must be an integer in {min}..={MAX_WINDOW}"
        ));
    }
    Ok(value as usize)
}

fn series_name(name: &str) -> Option<&'static str> {
    SERIES
        .into_iter()
        .find(|input| input.eq_ignore_ascii_case(name))
}

fn validate_expr(
    expr: &Expr,
    values: &impl Fn(&str) -> Result<Vec<f64>, String>,
    input: &mut impl FnMut(&str) -> Result<(), String>,
    depth: usize,
) -> Result<(), String> {
    if depth > MAX_DEPTH {
        return Err("formula exceeds expression depth limit".into());
    }
    match expr {
        Expr::Number(_) => {}
        Expr::Name(name) => input(name)?,
        Expr::Unary(_, child) => validate_expr(child, values, input, depth + 1)?,
        Expr::Binary(op, left, right) => {
            validate_expr(left, values, input, depth + 1)?;
            validate_expr(right, values, input, depth + 1)?;
            if *op == Op::Div && constant(right) == Some(0.0) {
                return Err("formula division by zero".into());
            }
        }
        Expr::Call(function, args, period) => {
            if matches!(function, Function::Tr | Function::Atr) {
                for name in ["high", "low", "close"] {
                    input(name)?;
                }
            }
            if let Some(period) = period {
                if let Expr::Name(name) = period.as_ref() {
                    for value in values(name)? {
                        window_size(value, *function)?;
                    }
                } else {
                    let value = match period.as_ref() {
                        Expr::Number(value) => *value,
                        Expr::Unary(Op::Sub, child)
                            if matches!(child.as_ref(), Expr::Number(_)) =>
                        {
                            constant(period).expect("numeric literal")
                        }
                        _ => {
                            return Err(format!(
                                "{function:?} window requires a numeric literal or parameter"
                            ))
                        }
                    };
                    window_size(value, *function)?;
                }
            }
            for arg in args {
                validate_expr(arg, values, input, depth + 1)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn validate(
    expression: &str,
    values: impl Fn(&str) -> Result<Vec<f64>, String>,
) -> Result<BTreeSet<&'static str>, String> {
    let mut inputs = BTreeSet::new();
    let mut input = |name: &str| {
        if let Some(series) = series_name(name) {
            inputs.insert(series);
        } else {
            values(name)?;
        }
        Ok(())
    };
    validate_expr(&parse(expression)?, &values, &mut input, 1)?;
    Ok(inputs)
}

pub(crate) fn parameter(value: &Value, name: &str) -> Result<f64, String> {
    value
        .as_f64()
        .filter(|value| value.is_finite())
        .ok_or_else(|| format!("unknown formula identifier or nonnumeric parameter: {name}"))
}

/// Number of observations required to seed composed formula windows.
pub(crate) fn lookback(
    expression: &str,
    parameter_max: impl Fn(&str) -> Option<f64>,
) -> Option<usize> {
    fn preceding(expr: &Expr, parameter_max: &impl Fn(&str) -> Option<f64>) -> Option<usize> {
        use Function::*;
        Some(match expr {
            Expr::Number(_) | Expr::Name(_) => 0,
            Expr::Unary(_, expr) => preceding(expr, parameter_max)?,
            Expr::Binary(_, left, right) => {
                preceding(left, parameter_max)?.max(preceding(right, parameter_max)?)
            }
            Expr::Call(function, args, period) => {
                let mut history = 0;
                for arg in args {
                    history = history.max(preceding(arg, parameter_max)?);
                }
                let n = if let Some(period) = period {
                    let value = match period.as_ref() {
                        Expr::Name(name) => parameter_max(name)?,
                        value => constant(value)?,
                    };
                    window_size(value, *function).ok()?
                } else {
                    0
                };
                history
                    + match function {
                        Sma | Ema | Wma | Std | Zscore | RollingMax | RollingMin | RollingSum => {
                            n - 1
                        }
                        Atr | Rsi | Roc | Mom | PctChange | Shift | Diff => n,
                        Tr | CrossAbove | CrossBelow => 1,
                        _ => 0,
                    }
            }
        })
    }
    preceding(&parse(expression).ok()?, &parameter_max).map(|history| history + 1)
}

fn flag(value: bool) -> f64 {
    u8::from(value) as f64
}

fn finite(value: f64) -> f64 {
    if value.is_finite() {
        value
    } else {
        f64::NAN
    }
}

type FormulaResult = Result<NumericHistory, ComputedFieldError>;

struct Frame<'a> {
    fields: &'a BTreeMap<String, StoredField>,
    series: fn(&str) -> Option<&str>,
    params: &'a BTreeMap<String, f64>,
    rows: usize,
    cols: usize,
}

impl Frame<'_> {
    fn evaluate(&self, expr: &Expr) -> FormulaResult {
        let mut output = match expr {
            Expr::Number(value) => self.scalar(*value)?,
            Expr::Name(name) => match (self.series)(name) {
                Some(name) => {
                    let column = self
                        .fields
                        .get(name)
                        .ok_or_else(|| ComputedFieldError::UnknownField(name.to_owned()))?;
                    NumericHistory::from_slice(column).map_err(ComputedFieldError::Resource)?
                }
                None => self.scalar(*self.params.get(name).ok_or_else(|| {
                    ComputedFieldError::InvalidParameter(format!(
                        "missing formula parameter {name}"
                    ))
                })?)?,
            },
            Expr::Unary(op, child) => {
                let mut child = self.evaluate(child)?;
                for value in child.iter_mut() {
                    *value = op.apply(0.0, *value);
                }
                child
            }
            Expr::Binary(op, left, right) => {
                let mut left = self.evaluate(left)?;
                let right = self.evaluate(right)?;
                for (a, b) in left.iter_mut().zip(right.iter()) {
                    *a = op.apply(*a, *b);
                }
                left
            }
            Expr::Call(function, args, window) => {
                let n = window
                    .as_ref()
                    .map(|window| {
                        let value = match window.as_ref() {
                            Expr::Name(name) => self.params.get(name).copied(),
                            expression => constant(expression),
                        }
                        .ok_or_else(|| {
                            ComputedFieldError::InvalidParameter(
                                "missing formula window parameter".into(),
                            )
                        })?;
                        window_size(value, *function).map_err(ComputedFieldError::InvalidParameter)
                    })
                    .transpose()?
                    .unwrap_or(0);
                let args = args
                    .iter()
                    .map(|arg| self.evaluate(arg))
                    .collect::<Result<Vec<_>, _>>()?;
                self.call(*function, &args, n)?
            }
        };
        for value in output.iter_mut() {
            *value = finite(*value);
        }
        Ok(output)
    }

    fn scalar(&self, value: f64) -> FormulaResult {
        let mut result = nan_history(self.rows, self.cols)?;
        result.fill(value);
        Ok(result)
    }

    fn call(&self, function: Function, args: &[NumericHistory], n: usize) -> FormulaResult {
        use Function::*;
        let (rows, cols) = (self.rows, self.cols);
        let x = || &args[0];
        match function {
            Sma => indicators::rolling_sma(x(), rows, cols, n),
            Ema => indicators::ema(x(), rows, cols, n),
            Std => indicators::rolling_stats(x(), rows, cols, n).map(|(_, std)| std),
            Zscore => indicators::rolling_zscore(x(), rows, cols, n),
            Rsi => indicators::rolling_rsi(x(), rows, cols, n),
            RollingMax => indicators::rolling_aggregate(x(), rows, cols, n, "rolling.max"),
            RollingMin => indicators::rolling_aggregate(x(), rows, cols, n, "rolling.min"),
            RollingSum => indicators::rolling_aggregate(x(), rows, cols, n, "rolling.sum"),
            Atr | Tr => {
                let high = field(self.fields, "high")?;
                let low = field(self.fields, "low")?;
                let close = field(self.fields, "close")?;
                if function == Atr {
                    indicators::average_true_range(high, low, close, rows, cols, n, "wilder")
                } else {
                    indicators::true_range(high, low, close, rows, cols)
                }
            }
            _ => self.elementwise(function, args, n),
        }
    }

    fn elementwise(&self, function: Function, args: &[NumericHistory], n: usize) -> FormulaResult {
        use Function::*;
        let mut output = nan_history(self.rows, self.cols)?;
        let cols = self.cols;
        let a = &args[0];
        for (i, value) in output.iter_mut().enumerate() {
            let row = i / cols;
            let x = a[i];
            let current = |k: usize| args[k][i];
            let prior = || a[i - n * cols];
            *value = match function {
                Shift if row >= n => prior(),
                Diff | Mom if row >= n => Op::Sub.apply(x, prior()),
                Roc | PctChange if row >= n => {
                    let change = Op::Div.apply(x, prior()) - 1.0;
                    if function == Roc {
                        100.0 * change
                    } else {
                        change
                    }
                }
                Wma if row + 1 >= n => {
                    let start = i - (n - 1) * cols;
                    let sum: f64 = (0..n)
                        .map(|offset| (offset + 1) as f64 * a[start + offset * cols])
                        .sum();
                    sum / (n * (n + 1) / 2) as f64
                }
                Abs => x.abs(),
                Log => x.ln(),
                Sqrt => x.sqrt(),
                Max if x.is_finite() && current(1).is_finite() => x.max(current(1)),
                Min if x.is_finite() && current(1).is_finite() => x.min(current(1)),
                Clip if x.is_finite()
                    && current(1).is_finite()
                    && current(2).is_finite()
                    && current(1) <= current(2) =>
                {
                    x.clamp(current(1), current(2))
                }
                If if x.is_finite() => current(if x != 0.0 { 1 } else { 2 }),
                CrossAbove | CrossBelow if row > 0 => {
                    let b = &args[1];
                    let previous = i - cols;
                    let (now, before) = if function == CrossAbove {
                        (Op::Gt, Op::Le)
                    } else {
                        (Op::Lt, Op::Ge)
                    };
                    Op::And.apply(now.apply(x, b[i]), before.apply(a[previous], b[previous]))
                }
                _ => f64::NAN,
            };
        }
        Ok(output)
    }
}

pub(crate) fn evaluate(
    expression: &str,
    params: &BTreeMap<String, f64>,
    fields: &BTreeMap<String, StoredField>,
    rows: usize,
    cols: usize,
) -> FormulaResult {
    let expression = parse(expression).map_err(ComputedFieldError::InvalidParameter)?;
    Frame {
        fields,
        series: |name| series_name(name),
        params,
        rows,
        cols,
    }
    .evaluate(&expression)
}

/// PIT formulas bind exact series names and use literal windows. They share
/// the parser, safety checks and numeric operators with strategy indicators.
pub(crate) struct SeriesFormula(Expr);

impl SeriesFormula {
    pub(crate) fn compile(expression: &str) -> Result<(Self, BTreeSet<String>), String> {
        let expr = parse(expression)?;
        let mut inputs = BTreeSet::new();
        validate_expr(
            &expr,
            &|_| Err("factor windows require numeric literals".into()),
            &mut |name| {
                inputs.insert(name.to_owned());
                Ok(())
            },
            1,
        )?;
        Ok((Self(expr), inputs))
    }

    pub(crate) fn evaluate(
        &self,
        fields: &BTreeMap<String, StoredField>,
        rows: usize,
    ) -> FormulaResult {
        Frame {
            fields,
            series: |name| Some(name),
            params: &BTreeMap::new(),
            rows,
            cols: 1,
        }
        .evaluate(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields(close: &[f64]) -> BTreeMap<String, StoredField> {
        let high = close.iter().map(|price| price + 1.0).collect::<Vec<_>>();
        let low = close.iter().map(|price| price - 1.0).collect::<Vec<_>>();
        [
            ("close", close),
            ("high", high.as_slice()),
            ("low", low.as_slice()),
        ]
        .into_iter()
        .map(|(name, prices)| {
            (
                name.to_owned(),
                StoredField::new(NumericHistory::from_slice(prices).unwrap()),
            )
        })
        .collect()
    }

    fn run(expression: &str, close: &[f64]) -> NumericHistory {
        evaluate(expression, &BTreeMap::new(), &fields(close), close.len(), 1).unwrap()
    }

    fn same(actual: &[f64], expected: &[f64]) {
        assert_eq!(actual.len(), expected.len());
        for (index, (&a, &b)) in actual.iter().zip(expected).enumerate() {
            assert!(
                (a.is_nan() && b.is_nan()) || (a - b).abs() < 1e-12,
                "{index}: {a} != {b}"
            );
        }
    }

    #[test]
    fn operator_precedence_nan_and_branch_selection() {
        let close = [2.0, 0.0, f64::NAN, 4.0];
        same(&run("1 + 2 * -3 == -5 && not 0 or 0", &close), &[1.0; 4]);
        same(&run("1 / Close", &close), &[0.5, f64::NAN, f64::NAN, 0.25]);
        same(
            &run("if(close == 0, -1, 1 / close)", &close),
            &[0.5, -1.0, f64::NAN, 0.25],
        );
        same(&run("not (close != 0)", &close), &[0.0, 1.0, f64::NAN, 0.0]);
    }

    #[test]
    fn rejects_syntax_lookahead_bad_windows_and_constant_zero_division() {
        for expression in [
            "close +",
            "sma(close, 3",
            "sma(close, 0)",
            "shift(close, -1)",
            "shift(close, close)",
            "wma(close, 10001)",
            "max(close)",
            "sma(close, 2.5)",
            "future(close)",
            "unbound + close",
            "open / (1 - 1)",
            "close + λ",
        ] {
            assert!(
                validate(expression, |_| Err("unknown parameter".into())).is_err(),
                "{expression}"
            );
        }
        assert!(validate("shift(close, n)", |_| Ok(vec![0.0, -1.0])).is_err());
        assert!(validate(&format!("{}1", "(".repeat(4096)), |_| unreachable!()).is_err());
        assert!(validate(&format!("{}1", "1+".repeat(35)), |_| unreachable!()).is_err());
        assert!(validate("lag(CLOSE, 0)", |_| unreachable!()).is_ok());
    }

    #[test]
    fn composition_uses_only_current_and_previous_rows() {
        let original = [1.0, 2.0, 3.0, 2.0, 1.0, 6.0, 3.0];
        let mut mutated = original;
        mutated[5..].fill(1e8);
        for expression in [
            "if(cross_above(ema(close, 2), wma(close, 3)), clip(roc(close, 2), 0, 100), lag(close, 1))",
            "abs(diff(close, 2)) + log(sqrt(max(close, 1))) + min(rolling_sum(close, 2), rolling_max(close, 2))",
            "rolling_min(close, 2) / tr() + pct_change(close, 2) + mom(close, 2)",
            "cross_below(close, sma(close, 2)) + std(close, 2)",
        ] {
            let full = run(expression, &original);
            same(&full[..5], &run(expression, &original[..5]));
            same(&full[..5], &run(expression, &mutated)[..5]);
        }
        assert_eq!(
            lookback("sma(lag(close, lag_bars), 20)", |_| Some(3.0)),
            Some(23)
        );
    }

    #[test]
    fn native_indicator_numeric_parity() {
        let close = (1..=80)
            .map(|n| 100.0 + n as f64 * 0.1 + (n as f64).sin())
            .collect::<Vec<_>>();
        let rows = close.len();
        let fields = fields(&close);
        let high = field(&fields, "high").unwrap();
        let low = field(&fields, "low").unwrap();
        let sma20 = indicators::rolling_sma(&close, rows, 1, 20).unwrap();
        let sma50 = indicators::rolling_sma(&close, rows, 1, 50).unwrap();
        let crossover = sma20
            .iter()
            .zip(sma50.iter())
            .map(|(&a, &b)| {
                if a.is_nan() || b.is_nan() {
                    f64::NAN
                } else {
                    flag(a > b)
                }
            })
            .collect::<Vec<_>>();
        same(&run("sma(close, 20) > sma(close, 50)", &close), &crossover);
        same(
            &run("rsi(close, 14)", &close),
            &indicators::rolling_rsi(&close, rows, 1, 14).unwrap(),
        );
        same(
            &run("atr(14)", &close),
            &indicators::average_true_range(high, low, &close, rows, 1, 14, "wilder").unwrap(),
        );
        same(
            &run("zscore(close, 20)", &close),
            &indicators::rolling_zscore(&close, rows, 1, 20).unwrap(),
        );
    }
}
