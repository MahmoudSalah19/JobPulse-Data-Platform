{% docs __overview__ %}
# JobPulse: dbt documentation

JobPulse compares what Egyptian computer-science programs teach with what the Egyptian job market (Wuzzuf) asks for, and shows the gap skill by skill.

**Layers:** Sources (CSV, Kafka) → Bronze (ODS) → Silver (STG) → Gold (DWH star schema) → **Marts** (the dbt views in this project, schema `mart`) → Power BI.

**Where to start**
- Looking for a table to report on? Open the **mart** models in the left tree. `mart_skill_gap` is the main one.
- Want to see where data comes from? Open any model and click the **Lineage** button (bottom right).
- Need the full inventory, owners, refresh and quality rules? Read `docs/DATA_CATALOG.md`. Column meanings in more detail: `docs/DATA_DICTIONARY.md`.

**Trust levels** (shown in each table's *meta*): *Certified* (marts, DWH facts), *Standard* (DWH dimensions), *Internal* (STG, ODS).

**Conventions:** missing text is `Not stated`; an unresolved dimension member is the `Unknown` row (key -1); missing numbers and dates stay NULL. `mart_skill_gap` keeps one snapshot per scraping day: always filter `is_latest_snapshot = TRUE`.
{% enddocs %}
