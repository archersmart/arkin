INSERT INTO placeholder(id, name, namespace, previous_id, uid, created, deleted, value extra_fields)
VALUES ((SELECT GREATEST(COALESCE((SELECT MAX(id) FROM placeholder), 0), COALESCE((SELECT id FROM compaction WHERE name = 'placeholder'), 0)) + 1),
        $1,
        $2,
        $3,
        $4,
        $5,
        $6,
        $7 extra_vals) RETURNING id;
