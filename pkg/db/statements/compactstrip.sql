UPDATE placeholder
SET value = ''
WHERE id IN (
    SELECT id
    FROM (SELECT id,
                 created,
                 value,
                 row_number() OVER (PARTITION BY namespace, name ORDER BY id DESC) AS rn
          FROM placeholder
          WHERE id <= coalesce(
                  (SELECT id
                   FROM compaction
                   WHERE name = 'placeholder')
              , 0)
          ) AS subquery
    WHERE rn > 1 AND created = 1 AND value != ''
    ORDER BY id
    LIMIT 500
    );
