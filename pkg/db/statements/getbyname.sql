SELECT id,
       name,
       namespace,
       previous_id,
       uid,
       CASE WHEN created = 1 OR previous_id IS NULL THEN 1 ELSE 0 END AS created,
       deleted,
       value
FROM (SELECT id,
             name,
             namespace,
             previous_id,
             uid,
             created,
             deleted,
             value,
             row_number() OVER (PARTITION BY namespace, name ORDER BY id DESC) AS rn
      FROM placeholder
      WHERE name = $1) AS r
WHERE rn = 1
  AND deleted = 0
ORDER BY id
LIMIT 1
