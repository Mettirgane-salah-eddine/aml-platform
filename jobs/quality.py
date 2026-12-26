"""Great Expectations: the 4 checks, on a Spark DataFrame."""
import json
import os

import great_expectations as gx
import great_expectations.expectations as gxe

import common as c


def validate(df, name="silver_input", report="quality_report.json"):
    context = gx.get_context(mode="ephemeral")
    batch_def = (context.data_sources.add_spark(name="spark")
                 .add_dataframe_asset(name=name)
                 .add_batch_definition_whole_dataframe("all"))
    suite = context.suites.add(gx.ExpectationSuite(name="transactions"))
    # mostly=0.99: stop the pipeline only if more than 1 % of rows are bad (bad rows are quarantined)
    suite.add_expectation(gxe.ExpectColumnValuesToBeBetween(column="montant", min_value=0, strict_min=True, mostly=0.99))
    suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column="date_transaction", mostly=0.99))
    suite.add_expectation(gxe.ExpectColumnValuesToBeUnique(column="id_transaction"))
    suite.add_expectation(gxe.ExpectColumnValuesToBeInSet(column="devise", value_set=list(c.RATES_TO_EUR), mostly=0.99))

    result = batch_def.get_batch(batch_parameters={"dataframe": df}).validate(suite)
    os.makedirs(c.LAKE, exist_ok=True)
    with open(f"{c.LAKE}/{report}", "w") as f:
        json.dump(result.to_json_dict(), f, indent=2, default=str)
    for r in result.results:
        print(("PASS " if r.success else "FAIL ") + r.expectation_config.type,
              "| bad values:", r.result.get("unexpected_count"))
    return result.success
