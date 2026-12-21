SELECT id,
       name,
       namespace,
       previous_id,
       uid,
       CASE WHEN created = 1 OR previous_id IS NULL THEN 1 ELSE 0 END AS created,
       deleted,
       value
FROM placeholder
WHERE namespace = $1
  AND name = $2
ORDER BY id DESC
LIMIT 1
