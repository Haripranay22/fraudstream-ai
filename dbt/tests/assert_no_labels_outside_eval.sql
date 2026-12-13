-- Leakage guard (CLAUDE.md rule #1-#2): label columns may exist only in EVAL and in stg_labels.
-- Any row returned = a label column leaked into a table the pipeline or the explainer reads.
select table_schema, table_name, column_name
from {{ target.database }}.information_schema.columns
where column_name in ('FRAUD_PATTERN', 'ATTACK_ID', 'ATTACK_SEQ', 'LABEL_TIME', 'IS_FRAUD')
  and table_schema in ('STAGING', 'MARTS')
  and table_name <> 'STG_LABELS'
