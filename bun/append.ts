import type { Database } from 'bun:sqlite'
import { planAppend, type Decision, type Producer } from './planner'
import type { AppendOptions, Head } from './model'
import { touch } from './retention'
import { integer, invalid, mediaType, StreamError } from './model'

type Sequence = Pick<Producer, 'epoch' | 'seq'>

function previous(db: Database, stream: number, producer: Producer | undefined) {
  if (!producer) return null
  integer(producer.epoch)
  integer(producer.seq)
  if (!producer.id.trim()) invalid('Empty producer ID')
  return db
    .query<Sequence, [number, string]>(
      'SELECT epoch,seq FROM ds_writer WHERE stream=? AND writer=?',
    )
    .get(stream, producer.id)
}

function reject(plan: Decision, producer: Producer | undefined): never {
  if (plan.current !== undefined) {
    throw new StreamError(403, 'Stale producer', { 'Producer-Epoch': String(plan.current) })
  }
  if (plan.expected !== undefined && producer) {
    throw new StreamError(409, 'Producer sequence gap', {
      'Producer-Expected-Seq': String(plan.expected),
      'Producer-Received-Seq': String(producer.seq),
    })
  }
  if (plan.status === 409) {
    throw new StreamError(409, 'Stream closed', {
      'Stream-Closed': 'true',
      'Stream-Next-Offset': plan.offset,
    })
  }
  invalid('Invalid append')
}

export function insert(
  db: Database,
  stream: number,
  position: number,
  end: number,
  body: Uint8Array,
) {
  db.query('INSERT INTO ds_record(stream,position,batchEnd,body) VALUES (?,?,?,?)').run(
    stream,
    position,
    end,
    body,
  )
}

function storeRows(db: Database, head: Head, body: Uint8Array, plan: Decision) {
  const { ranges, tail } = plan
  if (tail === head.tail) return
  if (!ranges) return insert(db, head.id, tail, tail, body)
  if (ranges.length !== (tail - head.tail) * 2) throw new Error('Invalid native record count')
  for (let i = 0; i < ranges.length; i += 2) {
    const record = body.subarray(ranges[i], ranges[i + 1])
    insert(db, head.id, head.tail + i / 2 + 1, tail, record)
  }
}

function saveProducer(db: Database, stream: number, producer: Producer) {
  db.query(`INSERT INTO ds_writer(stream,writer,epoch,seq) VALUES(?,?,?,?)
      ON CONFLICT(stream,writer) DO UPDATE SET epoch=excluded.epoch,seq=excluded.seq`).run(
    stream,
    producer.id,
    producer.epoch,
    producer.seq,
  )
}

function advance(db: Database, head: Head, tail: number, opts: AppendOptions, now: number) {
  const closedBy = opts.close ? opts.producer?.id : null
  const expires = head.ttl === null ? head.expires : now + head.ttl * 1000
  const result = db
    .query(`UPDATE ds_log SET tail=?,closed=?,closedBy=?,lastSeq=?,expires=?
    WHERE id=? AND tail=? AND closed=0`)
    .run(
      tail,
      Number(Boolean(opts.close)),
      closedBy ?? null,
      opts.seq ?? head.lastSeq,
      expires,
      head.id,
      head.tail,
    )
  if (result.changes !== 1) throw new Error('Stream changed during append')
}

function writeState(head: Head, opts: AppendOptions, prior: Sequence | null, initial: boolean) {
  const { seq, producer } = opts
  const guarded =
    Boolean(head.closed) ||
    opts.close === true ||
    producer !== undefined ||
    seq !== undefined ||
    initial
  return guarded
    ? {
        initial,
        closed: Boolean(head.closed),
        close: opts.close ?? false,
        ...(head.closedBy && { closedBy: head.closedBy }),
        ...(producer && { producer }),
        ...(prior && { prior }),
        ...(seq !== undefined && { seq }),
        ...(seq !== undefined && head.lastSeq !== null && { lastSeq: head.lastSeq }),
      }
    : undefined
}

export function append(
  db: Database,
  head: Head,
  body: Uint8Array,
  opts: AppendOptions,
  now: number,
  initial = false,
) {
  if (body.length && opts.contentType !== undefined && mediaType(opts.contentType) !== head.mime) {
    throw new StreamError(409, 'Content type mismatch')
  }
  const { producer } = opts
  const prior = previous(db, head.id, producer)
  const state = writeState(head, opts, prior, initial)
  const plan = planAppend(body, head.tail, head.mime === 'application/json', state)
  if (plan.status === 409 && !head.closed && plan.expected === undefined)
    throw new StreamError(409, 'Stream sequence must increase')
  if (plan.status !== 200 && plan.status !== 204) reject(plan, producer)
  const duplicate = plan.status === 204
  const receipt = {
    offset: plan.offset,
    duplicate,
    closed: Boolean(head.closed || opts.close),
    producerSeq: duplicate ? prior?.seq : producer?.seq,
  }
  if (duplicate) {
    touch(db, head, now)
    return receipt
  }
  storeRows(db, head, body, plan)
  if (producer) saveProducer(db, head.id, producer)
  advance(db, head, plan.tail, opts, now)
  return receipt
}

export type Receipt = ReturnType<typeof append>
