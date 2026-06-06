import os
from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col

def main():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # Set configuration
    config = t_env.get_config().get_configuration()
    config.set_string("pipeline.name", "Feature Engineering Pipeline")
    
    # 1. Source Table: user_events
    t_env.execute_sql("""
    CREATE TABLE user_events (
      user_id STRING,
      content_id STRING,
      event_type STRING,
      dwell_time_ms INT,
      `timestamp` STRING,
      ts AS TO_TIMESTAMP(REPLACE(REPLACE(`timestamp`, 'T', ' '), 'Z', ''), 'yyyy-MM-dd HH:mm:ss'),
      WATERMARK FOR ts AS ts - INTERVAL '30' SECONDS
    ) WITH (
      'connector' = 'kafka',
      'topic' = 'user-events',
      'properties.bootstrap.servers' = 'kafka:9092',
      'properties.group.id' = 'flink-feature-group',
      'format' = 'json',
      'json.ignore-parse-errors' = 'true',
      'scan.startup.mode' = 'latest-offset'
    )
    """)

    # 2. Source Table: content_metadata (Temporal Table)
    t_env.execute_sql("""
    CREATE TABLE content_metadata (
      content_id STRING,
      category STRING,
      creator_id STRING,
      publish_timestamp STRING,
      ts AS TO_TIMESTAMP(REPLACE(REPLACE(publish_timestamp, 'T', ' '), 'Z', ''), 'yyyy-MM-dd HH:mm:ss'),
      WATERMARK FOR ts AS ts - INTERVAL '0' SECOND,
      PRIMARY KEY (content_id) NOT ENFORCED
    ) WITH (
      'connector' = 'upsert-kafka',
      'topic' = 'content-metadata',
      'properties.bootstrap.servers' = 'kafka:9092',
      'key.format' = 'raw',
      'value.format' = 'json'
    )
    """)

    # 3. Sink Table: feature_store
    t_env.execute_sql("""
    CREATE TABLE feature_store (
      record_key STRING,
      entity_id STRING,
      feature_name STRING,
      feature_value DOUBLE,
      computed_at STRING
    ) WITH (
      'connector' = 'kafka',
      'topic' = 'feature-store',
      'properties.bootstrap.servers' = 'kafka:9092',
      'key.format' = 'raw',
      'key.fields' = 'record_key',
      'value.format' = 'json',
      'value.fields-include' = 'EXCEPT_KEY'
    )
    """)

    # Create Enriched Events View
    t_env.execute_sql("""
    CREATE VIEW enriched_events AS
    SELECT u.user_id, c.category, u.ts 
    FROM user_events u
    JOIN content_metadata FOR SYSTEM_TIME AS OF u.ts AS c
    ON u.content_id = c.content_id
    """)

    # INSERT into Feature Store (All features unioned)
    statement_set = t_env.create_statement_set()

    # User Feature: click_rate (1-hour tumbling)
    statement_set.add_insert_sql("""
    INSERT INTO feature_store
    SELECT 
      user_id || ':click_rate' AS record_key,
      user_id AS entity_id,
      'click_rate' AS feature_name,
      CAST(SUM(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*) AS feature_value,
      DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
    FROM TABLE(
      TUMBLE(TABLE user_events, DESCRIPTOR(ts), INTERVAL '1' HOUR)
    )
    GROUP BY user_id, window_start, window_end
    """)

    # User Feature: avg_dwell_time (1-hour tumbling)
    statement_set.add_insert_sql("""
    INSERT INTO feature_store
    SELECT 
      user_id || ':avg_dwell_time' AS record_key,
      user_id AS entity_id,
      'avg_dwell_time' AS feature_name,
      CAST(AVG(dwell_time_ms) AS DOUBLE) AS feature_value,
      DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
    FROM TABLE(
      TUMBLE(TABLE user_events, DESCRIPTOR(ts), INTERVAL '1' HOUR)
    )
    GROUP BY user_id, window_start, window_end
    """)

    # Content Feature: engagement_rate (15-min sliding, 5-min slide)
    statement_set.add_insert_sql("""
    INSERT INTO feature_store
    SELECT 
      content_id || ':engagement_rate' AS record_key,
      content_id AS entity_id,
      'engagement_rate' AS feature_name,
      CASE WHEN SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) = 0 THEN 0.0 
           ELSE CAST(SUM(CASE WHEN event_type IN ('like', 'share') THEN 1 ELSE 0 END) AS DOUBLE) / SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) 
      END AS feature_value,
      DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
    FROM TABLE(
      HOP(TABLE user_events, DESCRIPTOR(ts), INTERVAL '5' MINUTE, INTERVAL '15' MINUTE)
    )
    GROUP BY content_id, window_start, window_end
    """)

    # Cross Feature: category_affinity_score (1-hour tumbling on enriched events)
    statement_set.add_insert_sql("""
    INSERT INTO feature_store
    SELECT 
      user_id || ':category_affinity_score_' || category AS record_key,
      user_id AS entity_id,
      'category_affinity_score_' || category AS feature_name,
      CAST(COUNT(*) AS DOUBLE) AS feature_value,
      DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
    FROM TABLE(
      TUMBLE(TABLE enriched_events, DESCRIPTOR(ts), INTERVAL '1' HOUR)
    )
    GROUP BY user_id, category, window_start, window_end
    """)

    # Execute all queries
    statement_set.execute()

if __name__ == '__main__':
    main()
