-- 仅用于隔离库验证查询计划。固定样本，不对生产负载作推断。
BEGIN;
DO $$
BEGIN
    IF current_database() !~ '_test$' OR EXISTS (SELECT FROM libraries)
        THEN RAISE EXCEPTION 'Use an empty *_test database'; END IF;
END $$;
INSERT INTO libraries(id,name,type) VALUES (10,'A','movies'),(11,'B','movies');
INSERT INTO content_identities(id,type) OVERRIDING SYSTEM VALUE
    SELECT i,'Movie' FROM generate_series(1,10000) i;
INSERT INTO media_entities(id,content_id,library_id,name,type)
    SELECT i,i,CASE WHEN i<=5000 THEN 10 ELSE 11 END,'影片'||i,'Movie'
    FROM generate_series(1,10000) i;
INSERT INTO media_presentations(id,entity_id,library_id) SELECT id,id,library_id FROM media_entities;
INSERT INTO media_versions(id,presentation_id,entity_id,library_id,path)
    SELECT e.id*2+v+100,e.id,e.id,e.library_id,'/dir/'||e.id||'.'||v||'.mkv'
    FROM media_entities e CROSS JOIN generate_series(0,1) v;
INSERT INTO people(id,name) SELECT 30000+i,'演员'||(i%900)
    FROM generate_series(1,1000) i;
INSERT INTO person_credits(entity_id,ordinal,person_id,credited_name,person_type)
    SELECT e.id,v,p.id,p.name,'Actor' FROM media_entities e CROSS JOIN generate_series(0,9) v
    JOIN people p ON true WHERE p.id=30001+((e.id+v)%1000);
SET CONSTRAINTS ALL IMMEDIATE;
ANALYZE media_entities;
ANALYZE media_versions;
ANALYZE person_credits;
ANALYZE people;

-- 同一可见库，电影数与人物身份数。先核对结果再看计划。
DO $$
BEGIN
    IF (SELECT count(*) FROM media_entities WHERE library_id=10 AND type='Movie'
        AND primary_version_id IS NOT NULL) <> 5000
       OR (SELECT count(DISTINCT e.id) FROM media_entities e JOIN media_versions v ON v.entity_id=e.id
           WHERE e.library_id=10 AND e.type='Movie') <> 5000
       OR (SELECT count(DISTINCT c.person_id) FROM media_entities e JOIN person_credits c ON c.entity_id=e.id
           WHERE e.library_id=10 AND e.primary_version_id IS NOT NULL) <> 1000
    THEN RAISE EXCEPTION 'Cardinality mismatch'; END IF;
END $$;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)
SELECT count(*) FROM media_entities WHERE library_id=10 AND type='Movie' AND primary_version_id IS NOT NULL;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)
SELECT count(DISTINCT e.id) FROM media_entities e JOIN media_versions v ON v.entity_id=e.id
WHERE e.library_id=10 AND e.type='Movie';
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)
SELECT count(DISTINCT c.person_id) FROM media_entities e JOIN person_credits c ON c.entity_id=e.id
WHERE e.library_id=10 AND e.primary_version_id IS NOT NULL;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)
SELECT count(DISTINCT e.id) FROM person_credits c JOIN media_entities e ON c.entity_id=e.id
WHERE c.person_id=30001 AND c.person_type='Actor' AND e.library_id=10
AND e.type='Movie' AND e.primary_version_id IS NOT NULL;
ROLLBACK;
