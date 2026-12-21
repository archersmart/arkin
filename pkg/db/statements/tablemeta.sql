SELECT GREATEST(COALESCE((SELECT max(id) FROM placeholder), 0),
                COALESCE((SELECT c.id
                          FROM compaction AS c
                          WHERE c.name = 'placeholder'), 0)) AS max_id,
       COALESCE((SELECT c.id
                 FROM compaction AS c
                 WHERE c.name = 'placeholder'), 0)           AS compaction_id
