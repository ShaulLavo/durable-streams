WITH RECURSIVE chain(id,parent,lo,hi) AS (
    SELECT id,parent,inherited,tail FROM ds_log WHERE id=?1
    UNION ALL
    SELECT l.id,l.parent,l.inherited,min(c.hi,c.lo) FROM chain c
      JOIN ds_log l ON l.id=c.parent WHERE min(c.hi,c.lo)>?2
  )
  SELECT r.position,r.body,min(r.batchEnd,c.hi) AS batchEnd
    FROM chain c JOIN ds_record r ON r.stream=c.id
    WHERE r.position>max(?2,c.lo) AND r.position<=min(?3,c.hi) ORDER BY position
