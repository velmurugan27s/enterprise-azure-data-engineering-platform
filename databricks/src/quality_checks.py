"""Lightweight data-quality gates. Each check returns a dict; run_checks raises on failure."""
from pyspark.sql import DataFrame, functions as F


def check_not_null(df: DataFrame, cols, table):
    out = []
    for c in cols:
        n = df.filter(F.col(c).isNull()).count()
        out.append({"table": table, "check": f"not_null:{c}", "failed_rows": n, "passed": n == 0})
    return out


def check_unique(df: DataFrame, cols, table):
    n = df.count() - df.dropDuplicates(cols).count()
    return [{"table": table, "check": f"unique:{'+'.join(cols)}", "failed_rows": n, "passed": n == 0}]


def check_fk(child: DataFrame, child_col, parent: DataFrame, parent_col, name):
    n = (child.select(child_col).distinct()
         .join(parent.select(F.col(parent_col).alias(child_col)).distinct(), child_col, "left_anti").count())
    return [{"table": name, "check": f"fk:{child_col}", "failed_rows": n, "passed": n == 0}]


def check_non_negative(df: DataFrame, col, table):
    n = df.filter(F.col(col) < 0).count()
    return [{"table": table, "check": f"non_negative:{col}", "failed_rows": n, "passed": n == 0}]


def run_checks(results):
    failed = [r for r in results if not r["passed"]]
    for r in results:
        print(("PASS " if r["passed"] else "FAIL ") + f'{r["table"]:<14} {r["check"]:<28} failed_rows={r["failed_rows"]}')
    if failed:
        raise AssertionError(f"{len(failed)} data-quality check(s) failed")
    return results
