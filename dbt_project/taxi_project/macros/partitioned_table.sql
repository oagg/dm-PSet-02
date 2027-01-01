{% materialization partitioned_table, adapter='postgres' %}
  {% set target = this.incorporate(type='table') %}
  {% set existing = load_cached_relation(this) %}
  {% set staging = adapter.quote(this.identifier ~ '__partition_data') %}
  {% set kind = config.require('partition_kind') %}
  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}
  {% call statement('stage') %}
    CREATE TEMP TABLE {{ staging }} ON COMMIT DROP AS {{ sql }}
  {% endcall %}
  {% if existing is not none %}
    {% do adapter.drop_relation(existing) %}
  {% endif %}
  {% call statement('parent') %}
    CREATE TABLE {{ target }} (LIKE {{ staging }} INCLUDING DEFAULTS)
    PARTITION BY
    {% if kind == 'range' %} RANGE (pickup_date)
    {% elif kind == 'hash' %} HASH (zone_key)
    {% elif kind == 'service' %} LIST (service_type)
    {% elif kind == 'payment' %} LIST (payment_type)
    {% else %} {{ exceptions.raise_compiler_error('Unknown partition_kind: ' ~ kind) }}
    {% endif %}
  {% endcall %}
  {% if kind == 'range' %}
    {% set months = run_query("SELECT DISTINCT DATE_TRUNC('month', pickup_date)::DATE AS m FROM " ~ staging ~ " ORDER BY m") %}
    {% for row in months %}
      {% set suffix = row[0].strftime('%Y_%m') %}
      {% call statement('partition_' ~ suffix) %}
        CREATE TABLE {{ target.schema }}.{{ adapter.quote(target.identifier ~ '_' ~ suffix) }}
        PARTITION OF {{ target }} FOR VALUES FROM ('{{ row[0] }}')
        TO (DATE '{{ row[0] }}' + INTERVAL '1 month')
      {% endcall %}
    {% endfor %}
    {% call statement('default_partition') %}
      CREATE TABLE {{ target.schema }}.{{ adapter.quote(target.identifier ~ '_default') }}
      PARTITION OF {{ target }} DEFAULT
    {% endcall %}
  {% elif kind == 'hash' %}
    {% for remainder in range(4) %}
      {% call statement('partition_' ~ remainder) %}
        CREATE TABLE {{ target.schema }}.{{ adapter.quote(target.identifier ~ '_p' ~ remainder) }}
        PARTITION OF {{ target }} FOR VALUES WITH (MODULUS 4, REMAINDER {{ remainder }})
      {% endcall %}
    {% endfor %}
  {% else %}
    {% set values = ['green','yellow'] if kind == 'service' else ['card','cash','other','unknown'] %}
    {% for value in values %}
      {% call statement('partition_' ~ value) %}
        CREATE TABLE {{ target.schema }}.{{ adapter.quote(target.identifier ~ '_' ~ value) }}
        PARTITION OF {{ target }} FOR VALUES IN ('{{ value }}')
      {% endcall %}
    {% endfor %}
  {% endif %}
  {% call statement('main') %}
    INSERT INTO {{ target }} SELECT * FROM {{ staging }}
  {% endcall %}
  {% call statement('analyze') %} ANALYZE {{ target }} {% endcall %}
  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {% do adapter.commit() %}
  {{ run_hooks(post_hooks, inside_transaction=False) }}
  {{ return({'relations': [target]}) }}
{% endmaterialization %}
