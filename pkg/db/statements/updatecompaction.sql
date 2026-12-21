INSERT INTO compaction(name, id)
VALUES ('placeholder',
        GREATEST(COALESCE((SELECT MAX(r.id) FROM placeholder AS r), 0),
                 COALESCE((SELECT c.id FROM compaction AS c WHERE c.name = 'placeholder'), 0)))
ON CONFLICT (name) DO UPDATE SET id = GREATEST(compaction.id, EXCLUDED.id);
