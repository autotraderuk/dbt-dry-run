{{
    config(
        materialized="incremental",
        on_schema_change="fail"
    )
}}

SELECT "foo" AS my_string
