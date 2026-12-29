SELECT r.position,r.body,min(r.batchEnd,c.hi) AS batchEnd
    FROM chain c JOIN ds_record r ON r.stream=c.id
    WHERE r.position>max(?2,c.lo) AND r.position<=min(?3,c.hi) ORDER BY position
