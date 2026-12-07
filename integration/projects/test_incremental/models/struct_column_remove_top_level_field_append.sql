{{
    config(
        materialized="incremental",
        on_schema_change="append_new_columns"
    )
}}

SELECT "foo" AS my_string
