use miette::{Result, miette};

use crate::{
    Row,
    core::types::Value,
    sql::{
        analyzer::{AnalyzedExpression, IsPredicateTarget},
        ast::operator::Operator,
        evaluator::{
            Evaluator, values_add, values_contains, values_divide, values_equal,
            values_greater_than, values_less_than, values_multiply, values_subtract,
        },
    },
};

pub struct ExpressionEvaluator;

impl Evaluator<Value> for ExpressionEvaluator {
    fn evaluate(&self, analyzed_expr: &AnalyzedExpression, row: &Row) -> Result<Value> {
        match analyzed_expr {
            AnalyzedExpression::Literal(value) => Ok(value.clone()),
            AnalyzedExpression::Column(column_reference, _) => {
                let row_val = row
                    .get_value(column_reference.index)
                    .unwrap_or(&Value::Null);

                Ok(row_val.clone())
            }
            AnalyzedExpression::BinaryExpr {
                left, op, right, ..
            } => {
                match op {
                    Operator::And => return self.evaluate_and(left, right, row),
                    Operator::Or => return self.evaluate_or(left, right, row),
                    _ => {}
                }

                // For Math/Comparison, we must evaluate both sides first
                let left_val = self.evaluate(left, row)?;
                let right_val = self.evaluate(right, row)?;

                match op {
                    // Math
                    Operator::Add => values_add(&left_val, &right_val),
                    Operator::Subtract => values_subtract(&left_val, &right_val),
                    Operator::Multiply => values_multiply(&left_val, &right_val),
                    Operator::Divide => values_divide(&left_val, &right_val),

                    Operator::Contains => values_contains(&left_val, &right_val),

                    // Comparisons (These now return Value::Boolean)
                    Operator::Equal => Ok(values_equal(&left_val, &right_val)),
                    Operator::NotEqual => {
                        let eq = match values_equal(&left_val, &right_val) {
                            Value::Bool(b) => Value::Bool(!b),
                            Value::Null => Value::Null,
                            _ => unreachable!("values_equal should only return Boolean or Null"),
                        };

                        Ok(eq)
                    }
                    Operator::GreaterThan => Ok(values_greater_than(&left_val, &right_val)),
                    Operator::LessThan => Ok(values_less_than(&left_val, &right_val)),
                    Operator::GreaterThanEqual => {
                        let less = values_less_than(&left_val, &right_val);
                        match less {
                            Value::Bool(b) => Ok(Value::Bool(!b)),
                            Value::Null => Ok(Value::Null),
                            _ => unreachable!("Comparison should either return a NULL or BOOL"),
                        }
                    }
                    Operator::LessThanEqual => {
                        let greater = values_greater_than(&left_val, &right_val);
                        match greater {
                            Value::Bool(b) => Ok(Value::Bool(!b)),
                            Value::Null => Ok(Value::Null),
                            _ => unreachable!("Comparison should either return a NULL or BOOL"),
                        }
                    }

                    _ => Err(miette!(
                        "Operator {:?} not implemented in ExpressionEvaluator",
                        op
                    )),
                }
            }
            AnalyzedExpression::InList {
                expr,
                list,
                negated,
            } => {
                // `x IN (a, b)` is `x = a OR x = b`: true on a match, else NULL if any
                // comparison was NULL, else false. So `1 NOT IN (2, NULL)` is NULL, not
                // true, and filters the row out.
                let value = self.evaluate(expr, row)?;
                let mut found = Value::Bool(false);
                for item in list {
                    match values_equal(&value, &self.evaluate(item, row)?) {
                        Value::Bool(true) => {
                            found = Value::Bool(true);
                            break;
                        }
                        Value::Null => found = Value::Null,
                        _ => {}
                    }
                }
                Ok(match (found, negated) {
                    (Value::Bool(found), true) => Value::Bool(!found),
                    (found, _) => found,
                })
            }
            AnalyzedExpression::IsPredicate {
                expr,
                predicate,
                negated,
            } => {
                let value = self.evaluate(expr, row)?;

                let match_against = match predicate {
                    IsPredicateTarget::True => Value::Bool(true),
                    IsPredicateTarget::False => Value::Bool(false),
                    IsPredicateTarget::Null => Value::Null,
                };

                let bool = if *negated {
                    value != match_against
                } else {
                    value == match_against
                };

                Ok(Value::Bool(bool))
            }
        }
    }
}

impl ExpressionEvaluator {
    /// Helper to determine if a Value is "True" in SQL logic
    fn is_truthy(val: &Value) -> bool {
        match val {
            Value::Bool(b) => *b,
            _ => false, // Null, 0, strings are all "False" in strict boolean logic
        }
    }

    fn evaluate_and(
        &self,
        left: &AnalyzedExpression,
        right: &AnalyzedExpression,
        row: &Row,
    ) -> Result<Value> {
        let left_val = self.evaluate(left, row)?;
        if !Self::is_truthy(&left_val) {
            return Ok(Value::Bool(false));
        }

        let right_val = self.evaluate(right, row)?;
        Ok(Value::Bool(Self::is_truthy(&right_val)))
    }

    fn evaluate_or(
        &self,
        left: &AnalyzedExpression,
        right: &AnalyzedExpression,
        row: &Row,
    ) -> Result<Value> {
        let left_val = self.evaluate(left, row)?;
        if Self::is_truthy(&left_val) {
            return Ok(Value::Bool(true));
        }

        let right_val = self.evaluate(right, row)?;
        Ok(Value::Bool(Self::is_truthy(&right_val)))
    }
}
