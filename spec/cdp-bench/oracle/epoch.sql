-- cdp-bench oracle: the policies of spec/cdp-bench/README.md as DuckDB SQL, run once per epoch by
-- CdpOracle. It is written from the README, not from the Flows, and reads only the dataset files
-- (loaded by CdpOracle into customers, attribute_updates, snapshot_events, stream_events, and
-- clock, with times as UTC epoch seconds). Stateless outputs are recomputed from all inputs at the
-- cutoff; the journeys are step functions over the oracle's own state tables, which persist
-- across epochs.
-- Run values are DuckDB variables: epoch, origin, prev_cutoff, cutoff, window_sec, wait_sec,
-- cap_sec, cap_count, and merge_policy (text). A change to a policy updates this file in the same
-- PR.

-- Erasure: a customer's first sealed deletion request, received at erased_sec, erases the records
-- received at or before it: the customer's CRM record, attribute updates, and event deliveries,
-- and the anonymous deliveries of the devices it was seen on in those deliveries
CREATE OR REPLACE TABLE erasures AS
SELECT customer_id, min(arrival_sec) AS erased_sec FROM deletion_requests
WHERE arrival_sec > getvariable('origin') AND arrival_sec <= getvariable('cutoff')
GROUP BY customer_id;

CREATE OR REPLACE TABLE deliveries AS
SELECT *, true AS from_snapshot FROM snapshot_events
UNION ALL
SELECT *, false FROM stream_events
WHERE arrival_sec > getvariable('origin') AND arrival_sec <= getvariable('cutoff');

CREATE OR REPLACE TABLE erased_devices AS
SELECT d.anonymous_id, max(x.erased_sec) AS erased_sec
FROM deliveries AS d JOIN erasures AS x ON d.customer_id = x.customer_id
WHERE d.anonymous_id IS NOT NULL AND d.arrival_sec <= x.erased_sec
GROUP BY d.anonymous_id;

CREATE OR REPLACE TABLE kept_deliveries AS
SELECT d.* FROM deliveries AS d
WHERE NOT EXISTS (
    SELECT 1 FROM erasures AS x WHERE x.customer_id = d.customer_id AND d.arrival_sec <= x.erased_sec
  )
  AND NOT (d.customer_id IS NULL AND EXISTS (
    SELECT 1 FROM erased_devices AS v
    WHERE v.anonymous_id = d.anonymous_id AND d.arrival_sec <= v.erased_sec
  ));

-- Sealing and duplicates: deliveries with origin < received_at <= cutoff are sealed; the first
-- kept delivery of an event id wins, and kept ids of the snapshot are already accepted
CREATE OR REPLACE TABLE events AS
WITH sealed AS (
  SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY arrival_sec) AS rn
  FROM kept_deliveries
  WHERE NOT from_snapshot
)
SELECT event_id, anonymous_id, customer_id, source, event_type, product_id, amount, event_sec,
  arrival_sec, 0 AS sealed_epoch, false AS is_late
FROM kept_deliveries WHERE from_snapshot
UNION ALL
SELECT s.event_id, s.anonymous_id, s.customer_id, s.source, s.event_type, s.product_id,
  s.amount, s.event_sec, s.arrival_sec, c.epoch AS sealed_epoch, s.event_sec <= c.prev_cutoff_sec AS is_late
FROM sealed AS s
JOIN clock AS c ON s.arrival_sec > c.prev_cutoff_sec AND s.arrival_sec <= c.cutoff_sec
WHERE s.rn = 1 AND NOT EXISTS (
  SELECT 1 FROM kept_deliveries AS p WHERE p.from_snapshot AND p.event_id = s.event_id
);

CREATE OR REPLACE TABLE customers_live AS
SELECT * FROM customers
WHERE customer_id NOT IN (SELECT customer_id FROM erasures);

CREATE OR REPLACE TABLE sealed_updates AS
SELECT u.* FROM attribute_updates AS u
WHERE u.arrival_sec > getvariable('origin') AND u.arrival_sec <= getvariable('cutoff')
  AND NOT EXISTS (
    SELECT 1 FROM erasures AS x WHERE x.customer_id = u.customer_id AND u.arrival_sec <= x.erased_sec
  );

-- Identity: typed key nodes; edges from the CRM (customer-email, customer-phone) and from events
-- with both ids (device-customer). A customer id missing from the CRM is a node too
CREATE OR REPLACE TABLE id_nodes AS
SELECT DISTINCT key_type, key_value, node FROM (
  SELECT 'customer_id' AS key_type, customer_id AS key_value, 'c:' || customer_id AS node
  FROM customers_live
  UNION ALL
  SELECT 'email', email, 'e:' || email FROM customers_live WHERE email IS NOT NULL
  UNION ALL
  SELECT 'phone', phone, 'p:' || phone FROM customers_live WHERE phone IS NOT NULL
  UNION ALL
  SELECT 'customer_id', customer_id, 'c:' || customer_id FROM events WHERE customer_id IS NOT NULL
  UNION ALL
  SELECT 'anonymous_id', anonymous_id, 'd:' || anonymous_id FROM events
  WHERE anonymous_id IS NOT NULL
);

CREATE OR REPLACE TABLE id_edges AS
WITH one_way AS (
  SELECT 'c:' || customer_id AS a, 'e:' || email AS b FROM customers_live WHERE email IS NOT NULL
  UNION ALL
  SELECT 'c:' || customer_id, 'p:' || phone FROM customers_live WHERE phone IS NOT NULL
  UNION ALL
  SELECT 'd:' || anonymous_id, 'c:' || customer_id FROM events
  WHERE anonymous_id IS NOT NULL AND customer_id IS NOT NULL
)
SELECT DISTINCT a, b FROM (SELECT a, b FROM one_way UNION ALL SELECT b, a FROM one_way);

-- Components to a fixpoint: every node reachable from a node, and the component is the smallest
CREATE OR REPLACE TABLE identity_map AS
WITH RECURSIVE reach(node, root) AS (
  SELECT node, node FROM id_nodes
  UNION
  SELECT e.b, r.root FROM reach AS r JOIN id_edges AS e ON r.node = e.a
)
SELECT n.key_type, n.key_value, n.node, c.component_id
FROM id_nodes AS n
JOIN (SELECT node, min(root) AS component_id FROM reach GROUP BY node) AS c ON n.node = c.node;

-- Unified profiles: one per component; each attribute's non-null value across the live CRM
-- records (event time and arrival: created_at) and the kept sealed updates (event time: updated_at,
-- arrival: received_at), by the merge policy: the latest by event time (event_time), the latest by
-- arrival (arrival), or an update before a CRM record, then the latest by event time
-- (source_priority). The greatest value wins a tie, and the value's time is the latest event time
-- among the records giving it
CREATE OR REPLACE TABLE profiles AS
WITH members AS (
  SELECT component_id AS profile_id, key_value AS customer_id FROM identity_map
  WHERE key_type = 'customer_id'
),
crm_values AS (
  SELECT customer_id, 'email' AS attribute, email AS value, created_sec AS attr_sec FROM customers_live
  UNION ALL SELECT customer_id, 'country', country, created_sec FROM customers_live
  UNION ALL SELECT customer_id, 'lifecycle_stage', lifecycle_stage, created_sec FROM customers_live
  UNION ALL SELECT customer_id, 'email_opt_in', email_opt_in::VARCHAR, created_sec FROM customers_live
  UNION ALL SELECT customer_id, 'push_opt_in', push_opt_in::VARCHAR, created_sec FROM customers_live
),
update_values AS (
  SELECT customer_id, 'lifecycle_stage' AS attribute, lifecycle_stage AS value, attr_sec,
    arrival_sec FROM sealed_updates
  UNION ALL SELECT customer_id, 'email_opt_in', email_opt_in::VARCHAR, attr_sec, arrival_sec
  FROM sealed_updates
  UNION ALL SELECT customer_id, 'push_opt_in', push_opt_in::VARCHAR, attr_sec, arrival_sec
  FROM sealed_updates
),
attribute_values AS (
  SELECT customer_id, attribute, value, attr_sec, 0 AS priority, attr_sec AS order_sec
  FROM crm_values
  UNION ALL
  SELECT customer_id, attribute, value, attr_sec,
    CASE WHEN getvariable('merge_policy') = 'source_priority' THEN 1 ELSE 0 END,
    CASE WHEN getvariable('merge_policy') = 'arrival' THEN arrival_sec ELSE attr_sec END
  FROM update_values
),
ranked AS (
  SELECT m.profile_id, v.attribute, v.value, v.attr_sec,
    row_number() OVER (
      PARTITION BY m.profile_id, v.attribute
      ORDER BY v.priority DESC, v.order_sec DESC, v.value DESC, v.attr_sec DESC
    ) AS rn
  FROM members AS m JOIN attribute_values AS v ON m.customer_id = v.customer_id
  WHERE v.value IS NOT NULL
),
latest AS (SELECT profile_id, attribute, value, attr_sec FROM ranked WHERE rn = 1)
SELECT p.profile_id,
  (SELECT min(customer_id) FROM members AS m WHERE m.profile_id = p.profile_id) AS customer_id,
  (SELECT value FROM latest AS l WHERE l.profile_id = p.profile_id AND l.attribute = 'email')
    AS email,
  (SELECT value FROM latest AS l WHERE l.profile_id = p.profile_id AND l.attribute = 'country')
    AS country,
  (SELECT value FROM latest AS l
    WHERE l.profile_id = p.profile_id AND l.attribute = 'lifecycle_stage') AS lifecycle_stage,
  (SELECT value = 'true' FROM latest AS l
    WHERE l.profile_id = p.profile_id AND l.attribute = 'email_opt_in') AS email_opt_in,
  (SELECT value = 'true' FROM latest AS l
    WHERE l.profile_id = p.profile_id AND l.attribute = 'push_opt_in') AS push_opt_in,
  (SELECT attr_sec FROM latest AS l
    WHERE l.profile_id = p.profile_id AND l.attribute = 'email_opt_in') AS email_opt_in_sec
FROM (SELECT DISTINCT component_id AS profile_id FROM identity_map) AS p;

-- Profile events: an accepted event is a profile event of every event source it matches, keyed by
-- the profile of its customer, or of its device when it has none
CREATE OR REPLACE TABLE profile_events AS
WITH event_sources(event_source, source, event_type) AS (
  VALUES ('web', 'web', NULL), ('app', 'ios', NULL), ('app', 'android', NULL),
    ('email', 'email', NULL), ('orders', NULL, 'purchase')
),
keyed AS (
  SELECT event_id, source, event_type, product_id, amount, event_sec,
    CASE WHEN customer_id IS NULL THEN 'd:' || anonymous_id ELSE 'c:' || customer_id END AS node
  FROM events
  WHERE customer_id IS NOT NULL OR anonymous_id IS NOT NULL
)
SELECT s.event_source, m.component_id AS profile_id, k.node, k.event_id, k.event_type,
  k.product_id, k.amount, k.event_sec
FROM keyed AS k
JOIN event_sources AS s
  ON (s.source IS NULL OR s.source = k.source)
  AND (s.event_type IS NULL OR s.event_type = k.event_type)
JOIN identity_map AS m ON m.node = k.node;

-- Computed attributes, the base definitions: orders ever, spend ever in cents, first and last
-- event time, distinct products ever, carts in the window, and the most frequent product in the
-- window (ties to the smallest id, with its count). A profile has a row when an event counts
CREATE OR REPLACE TABLE profile_attributes_computed AS
WITH any_source AS (
  SELECT DISTINCT profile_id, event_id, event_type, product_id, event_sec FROM profile_events
),
in_window AS (
  SELECT * FROM any_source
  WHERE event_sec > getvariable('cutoff') - getvariable('window_sec')
    AND event_sec <= getvariable('cutoff')
),
orders AS (SELECT * FROM profile_events WHERE event_source = 'orders'),
products AS (
  SELECT profile_id, product_id, count(*) AS n,
    row_number() OVER (PARTITION BY profile_id ORDER BY count(*) DESC, product_id) AS pos
  FROM in_window
  WHERE product_id IS NOT NULL
  GROUP BY profile_id, product_id
)
SELECT profile_id, 'orders_ever' AS attribute, count(*) AS num_value, '' AS text_value
FROM orders GROUP BY profile_id
UNION ALL
SELECT profile_id, 'spend_ever', sum(CAST(round(amount * 100) AS BIGINT)), ''
FROM orders WHERE amount IS NOT NULL GROUP BY profile_id
UNION ALL
SELECT profile_id, 'first_seen', min(event_sec), '' FROM any_source GROUP BY profile_id
UNION ALL
SELECT profile_id, 'last_seen', max(event_sec), '' FROM any_source GROUP BY profile_id
UNION ALL
SELECT profile_id, 'products_ever', count(DISTINCT product_id), ''
FROM any_source WHERE product_id IS NOT NULL GROUP BY profile_id
UNION ALL
SELECT profile_id, 'carts_window', count(*), ''
FROM in_window WHERE event_type = 'add_to_cart' GROUP BY profile_id
UNION ALL
SELECT profile_id, 'top_product', n, product_id FROM products WHERE pos = 1;

-- Cart window: the latest add_to_cart per key in (cutoff - window, cutoff]
CREATE OR REPLACE TABLE cart_window AS
SELECT CASE WHEN customer_id IS NULL THEN 'anonymous_id' ELSE 'customer_id' END AS key_type,
  coalesce(customer_id, anonymous_id) AS key_value, max(event_sec) AS last_sec
FROM events
WHERE event_type = 'add_to_cart'
  AND event_sec > getvariable('cutoff') - getvariable('window_sec')
  AND event_sec <= getvariable('cutoff')
  AND (customer_id IS NOT NULL OR anonymous_id IS NOT NULL)
GROUP BY 1, 2;

-- Cart customers: known customers with their own cart in the window
CREATE OR REPLACE TABLE cart_customers AS
SELECT key_value AS customer_id FROM cart_window WHERE key_type = 'customer_id';

-- Audiences, and the membership of the previous epoch for the changes (empty before the first)
CREATE OR REPLACE TABLE audience_prior AS SELECT * FROM audience_members;

CREATE OR REPLACE TABLE audience_members AS
WITH cart_recent AS (
  SELECT DISTINCT m.component_id AS profile_id
  FROM cart_window AS w
  JOIN identity_map AS m
    ON m.node = CASE WHEN w.key_type = 'customer_id' THEN 'c:' ELSE 'd:' END || w.key_value
),
email_reachable AS (
  SELECT profile_id FROM profiles
  WHERE lifecycle_stage IN ('new', 'active') AND email_opt_in
),
reachable AS (
  SELECT profile_id FROM profiles AS p
  WHERE p.email_opt_in
    OR (p.push_opt_in AND EXISTS (
      SELECT 1 FROM profile_events AS e
      WHERE e.profile_id = p.profile_id AND e.event_source = 'app'
    ))
),
cart_known AS (
  SELECT DISTINCT m.component_id AS profile_id FROM cart_customers AS c
  JOIN identity_map AS m ON m.node = 'c:' || c.customer_id
),
purchased AS (
  SELECT DISTINCT profile_id FROM profile_events
  WHERE event_source = 'orders'
    AND event_sec > getvariable('cutoff') - getvariable('window_sec')
    AND event_sec <= getvariable('cutoff')
),
-- An unsubscribe later than the profile's email_opt_in value when that value is true; a re-opt-in
-- at or after the unsubscribe clears it
unsubscribed AS (
  SELECT DISTINCT e.profile_id FROM profile_events AS e
  JOIN profiles AS p ON p.profile_id = e.profile_id
  WHERE e.event_source = 'email' AND e.event_type = 'email_unsubscribe'
    AND NOT coalesce(p.email_opt_in AND p.email_opt_in_sec >= e.event_sec, false)
),
cart_email AS (
  SELECT profile_id FROM cart_recent
  INTERSECT
  SELECT profile_id FROM email_reachable
  EXCEPT
  SELECT profile_id FROM unsubscribed
)
SELECT 'email_reachable' AS audience, profile_id FROM email_reachable
UNION ALL SELECT 'cart_recent', profile_id FROM cart_recent
UNION ALL SELECT 'reachable', profile_id FROM reachable
UNION ALL SELECT 'cart_email', profile_id FROM cart_email
UNION ALL SELECT 'cart_known', profile_id FROM cart_known
UNION ALL SELECT 'purchased', profile_id FROM purchased
UNION ALL SELECT 'unsubscribed', profile_id FROM unsubscribed;

-- Membership changes: entered when not a member after the previous epoch, exited when no longer
-- one (a profile merged away exits all its audiences, as it is no longer a profile)
INSERT INTO audience_changes
SELECT getvariable('epoch'), audience, profile_id, 'entered' FROM (
  SELECT audience, profile_id FROM audience_members
  EXCEPT
  SELECT audience, profile_id FROM audience_prior
)
UNION ALL
SELECT getvariable('epoch'), audience, profile_id, 'exited' FROM (
  SELECT audience, profile_id FROM audience_prior
  EXCEPT
  SELECT audience, profile_id FROM audience_members
);

-- Journey audiences: entry, goal, and exit of each journey. Journeys are keyed by the customer id
-- of the entry audience's profiles; goal and exit read the customer's current profile
CREATE OR REPLACE TABLE journey_audiences AS
SELECT * FROM (VALUES
  ('reminder', 'cart_known', 'purchased', NULL),
  ('recovery', 'cart_email', 'purchased', 'unsubscribed')
) AS t(journey, entry_audience, goal_audience, exit_audience);

CREATE OR REPLACE MACRO in_journey_audience(j, kind, customer) AS EXISTS (
  SELECT 1 FROM audience_members AS a
  JOIN journey_audiences AS d ON d.journey = j
  JOIN identity_map AS m ON m.node = 'c:' || customer
  WHERE a.profile_id = m.component_id
    AND a.audience = CASE kind WHEN 'goal' THEN d.goal_audience ELSE d.exit_audience END
);

-- Erasure in the journeys: the customers erased in this epoch lose their journey states and their
-- intents before the journeys step
CREATE OR REPLACE TABLE epoch_erasures AS
SELECT customer_id FROM erasures WHERE erased_sec > getvariable('prev_cutoff');

DELETE FROM journey_state WHERE customer_id IN (SELECT customer_id FROM epoch_erasures);
DELETE FROM intents WHERE customer_id IN (SELECT customer_id FROM epoch_erasures);
DELETE FROM recovery_state WHERE customer_id IN (SELECT customer_id FROM epoch_erasures);
DELETE FROM recovery_intents WHERE customer_id IN (SELECT customer_id FROM epoch_erasures);

-- Reminder journey: a customer of its entry audience enters and waits unless its profile already
-- has a customer in the journey (a merged person runs a journey once);
-- while waiting, goal_sec records the first cutoff at which its profile was in the goal audience;
-- when the wait expires a met goal converts, otherwise one reminder. Customers enter once
CREATE OR REPLACE TABLE journey_checked AS
SELECT customer_id, state, entered_sec, wait_until_sec, exited_sec,
  CASE WHEN state = 'waiting' AND goal_sec = -1 AND in_journey_audience('reminder', 'goal', customer_id)
    THEN getvariable('cutoff') ELSE goal_sec END AS goal_sec
FROM journey_state;

CREATE OR REPLACE TABLE journey_advanced AS
SELECT customer_id, CASE WHEN goal_sec = -1 THEN 'reminded' ELSE 'converted' END AS state,
  entered_sec, wait_until_sec, getvariable('cutoff') AS exited_sec, goal_sec
FROM journey_checked
WHERE state = 'waiting' AND wait_until_sec <= getvariable('cutoff');

INSERT INTO intents
SELECT getvariable('epoch'), customer_id, 'reminder' FROM journey_advanced
WHERE state = 'reminded';

CREATE OR REPLACE TABLE journey_next AS
SELECT * FROM journey_checked
WHERE NOT (state = 'waiting' AND wait_until_sec <= getvariable('cutoff'))
UNION ALL
SELECT * FROM journey_advanced
UNION ALL
SELECT p.customer_id, 'waiting', getvariable('cutoff'),
  getvariable('cutoff') + getvariable('wait_sec'), -1, -1
FROM audience_members AS a
JOIN journey_audiences AS d ON d.journey = 'reminder' AND a.audience = d.entry_audience
JOIN profiles AS p ON p.profile_id = a.profile_id
WHERE p.customer_id IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM journey_state AS j JOIN identity_map AS m ON m.node = 'c:' || j.customer_id
    WHERE m.component_id = p.profile_id
  );

DELETE FROM journey_state;
INSERT INTO journey_state SELECT * FROM journey_next;

-- Recovery journey: goal, exit, and consent are those of the customer's current profile. Its
-- profile in the goal audience exits as purchased, else in the exit audience as opted_out; the
-- first wait ends with a push (push consent) or email intent, the second with a final_email
CREATE OR REPLACE TABLE recovery_active AS
SELECT r.*, m.component_id AS profile_id
FROM recovery_state AS r
JOIN identity_map AS m ON m.node = 'c:' || r.customer_id
WHERE r.state IN ('waiting', 'nudged');

CREATE OR REPLACE TABLE recovery_exits AS
SELECT customer_id,
  CASE WHEN purchased THEN 'purchased' ELSE 'opted_out' END AS state,
  entered_sec, next_sec, getvariable('cutoff') AS exited_sec
FROM (
  SELECT a.*,
    in_journey_audience('recovery', 'goal', a.customer_id) AS purchased,
    in_journey_audience('recovery', 'exit', a.customer_id) AS unsubscribed
  FROM recovery_active AS a
)
WHERE purchased OR unsubscribed;

CREATE OR REPLACE TABLE recovery_due AS
SELECT a.* FROM recovery_active AS a
WHERE a.next_sec <= getvariable('cutoff')
  AND NOT EXISTS (SELECT 1 FROM recovery_exits AS x WHERE x.customer_id = a.customer_id);

-- Frequency cap: intents of either journey sent by cutoffs in (cutoff - cap, cutoff]; the
-- reminder journey's reminders of this epoch count
CREATE OR REPLACE TABLE recovery_new_intents AS
WITH recent AS (
  SELECT i.customer_id FROM intents AS i JOIN clock AS k ON i.epoch = k.epoch
  WHERE k.cutoff_sec > getvariable('cutoff') - getvariable('cap_sec')
    AND k.cutoff_sec <= getvariable('cutoff')
  UNION ALL
  SELECT i.customer_id FROM recovery_intents AS i JOIN clock AS k ON i.epoch = k.epoch
  WHERE i.status = 'sent' AND k.cutoff_sec > getvariable('cutoff') - getvariable('cap_sec')
    AND k.cutoff_sec <= getvariable('cutoff')
)
SELECT getvariable('epoch') AS epoch, d.customer_id,
  CASE WHEN d.state = 'nudged' THEN 'final_email'
    WHEN p.push_opt_in THEN 'push' ELSE 'email' END AS action,
  CASE WHEN (SELECT count(*) FROM recent AS r WHERE r.customer_id = d.customer_id)
    >= getvariable('cap_count') THEN 'suppressed' ELSE 'sent' END AS status
FROM recovery_due AS d
JOIN profiles AS p ON p.profile_id = d.profile_id;

CREATE OR REPLACE TABLE recovery_next AS
SELECT r.* FROM recovery_state AS r
WHERE NOT EXISTS (SELECT 1 FROM recovery_exits AS x WHERE x.customer_id = r.customer_id)
  AND NOT EXISTS (SELECT 1 FROM recovery_due AS d WHERE d.customer_id = r.customer_id)
UNION ALL
SELECT * FROM recovery_exits
UNION ALL
SELECT customer_id,
  CASE WHEN state = 'waiting' THEN 'nudged' ELSE 'completed' END,
  entered_sec,
  CASE WHEN state = 'waiting' THEN getvariable('cutoff') + getvariable('wait_sec')
    ELSE next_sec END,
  CASE WHEN state = 'waiting' THEN -1 ELSE getvariable('cutoff') END
FROM recovery_due
UNION ALL
SELECT DISTINCT p.customer_id, 'waiting', getvariable('cutoff'),
  getvariable('cutoff') + getvariable('wait_sec'), -1
FROM audience_members AS a
JOIN journey_audiences AS d ON d.journey = 'recovery' AND a.audience = d.entry_audience
JOIN profiles AS p ON a.profile_id = p.profile_id
WHERE p.customer_id IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM recovery_state AS r JOIN identity_map AS m ON m.node = 'c:' || r.customer_id
    WHERE m.component_id = p.profile_id
  );

INSERT INTO recovery_intents SELECT * FROM recovery_new_intents;
DELETE FROM recovery_state;
INSERT INTO recovery_state SELECT * FROM recovery_next;

-- Statistics of the epoch
CREATE OR REPLACE TABLE stats AS
SELECT 'events_total' AS metric, count(*) AS value FROM events
UNION ALL
SELECT 'arrivals_sealed', count(*) FROM stream_events
WHERE arrival_sec > getvariable('origin') AND arrival_sec <= getvariable('cutoff')
UNION ALL SELECT 'late_events', count(*) FROM events WHERE is_late
UNION ALL SELECT 'cart_customers', count(*) FROM cart_customers
UNION ALL SELECT state, count(*) FROM journey_state GROUP BY state
UNION ALL SELECT 'intents_total', count(*) FROM intents
UNION ALL SELECT 'profiles_total', count(*) FROM profiles
UNION ALL
SELECT 'audience_' || n.audience, count(a.profile_id)
FROM (VALUES ('cart_email'), ('cart_known'), ('cart_recent'), ('email_reachable'), ('purchased'),
  ('reachable'), ('unsubscribed')) AS n(audience)
LEFT JOIN audience_members AS a ON a.audience = n.audience
GROUP BY n.audience
UNION ALL
SELECT 'audience_' || c.change || '_' || n.audience, count(a.profile_id)
FROM (VALUES ('cart_email'), ('cart_known'), ('cart_recent'), ('email_reachable'), ('purchased'),
  ('reachable'), ('unsubscribed')) AS n(audience)
CROSS JOIN (VALUES ('entered'), ('exited')) AS c(change)
LEFT JOIN audience_changes AS a
  ON a.audience = n.audience AND a.change = c.change AND a.epoch = getvariable('epoch')
GROUP BY n.audience, c.change
UNION ALL SELECT 'identity_keys', count(*) FROM identity_map
UNION ALL SELECT 'identity_components', count(DISTINCT component_id) FROM identity_map
UNION ALL SELECT 'recovery_' || state, count(*) FROM recovery_state GROUP BY state
UNION ALL SELECT 'recovery_' || status, count(*) FROM recovery_intents GROUP BY status
UNION ALL SELECT 'erased_customers', count(*) FROM erasures;
