# Wire protocol

Shardos nodes talk in requests and answers: one request, one answer, over whatever `Transport` carries the bytes. The
election itself is primos' business; shardos only learns from it who leads and which version the leader published,
and fetches everything else from the leader directly. This page describes every byte, for anyone reading a capture,
writing a transport, or checking the codec.

The codec is internal (`org.lolaf.shardos.impl`). The format is versioned, and this page describes version 1 of both
the messages and the assignment.

## What triggers a request

| request | sent by | when | answers |
|---------|---------|------|---------|
| `FETCH` | a follower | primos reports a version newer than the assignment it holds | `ASSIGNMENT`, `NONE_YET`, `NOT_LEADER` |
| `HELLO` | a follower | it has no session with the current leader | `SESSION` |
| `RENEW` | a follower, `ACKNOWLEDGED` | every third of the lease, and on every new assignment | `RENEWED`, `PENDING`, `STALE`, `REFUSED` |
| `RELEASE` | a follower, `ACKNOWLEDGED` | it confirmed it stopped working on shards it was releasing | `RELEASED`, `STALE`, `REFUSED` |
| `ANNOUNCE` | a follower, `FENCED` | once per session and per change of weight or zone | `ANNOUNCED`, `REFUSED` |
| `HELD` | a new leader | a follower renewed on a newer assignment than the leader's own | `ASSIGNMENT`, `NONE_YET` |

The leader learns of a follower's weight and zone from its `RENEW` with `ACKNOWLEDGED`, and from its `ANNOUNCE` with
`FENCED`, which has no renewals. Any request but `HELD` sent to a node that does not lead is answered `NOT_LEADER`.

**Sessions make a recorded request worthless.** A `HELLO` carries a random nonce, and the leader answers with a fresh
session id that replaces the follower's previous one. Every later request names that session and a sequence number
above the last one accepted, or it is refused; a refused follower says `HELLO` again. Every answer to a request echoes
what identifies it, the nonce or the session and sequence, so a replayed answer cannot pass for the one awaited.

A follower has at most one of `HELLO`, `RENEW`, `RELEASE` and `ANNOUNCE` in flight, so they cannot reorder; a `FETCH`
runs beside them.

## Signing

Every request and every answer is signed: the message, then a tag of the message, made with the first configured secret
and the configured MAC algorithm, HMAC-SHA256 by default.

```
message bytes | tag (32 bytes with HMAC-SHA256)
```

The receiver checks the tag against each configured secret before it reads a single field, and refuses the bytes if
none matches. Nothing in the bytes says whether they are signed or with which algorithm: both are local settings every node
shares, so there is nothing for an attacker to strip or downgrade. The tag authenticates and does not encrypt. With
`unauthenticated(true)`, the bytes are the message alone.

Replaying a whole signed assignment buys nothing either: a node applies only an assignment in the term primos told it
about, at or past the version it was told, and newer than the one it holds.

## Messages

Integers are big-endian and unsigned. A node id is a u16.

### Requests

```
version u8 (1) | kind u8 | sender u16 | body
```

| kind | code | body |
|------|------|------|
| `FETCH` | 1 | nothing |
| `HELLO` | 2 | nonce u64 |
| `HELD` | 8 | nothing |
| `RENEW` | 9 | session u64, sequence u64, held u8 (0 none, 1 an epoch), term u64, version u64, declared |
| `RELEASE` | 12 | session u64, sequence u64, term u64, version u64, count u16, then a u16 per shard |
| `ANNOUNCE` | 15 | session u64, sequence u64, declared |

`declared` is the sender's weight u16, its zone's length u8, then the zone in UTF-8. A `RENEW` names the epoch the
follower holds, so the leader knows which assignment its claim is about; a `RELEASE` names the epoch it confirms
under.

### Answers

```
version u8 (1) | kind u8 | body
```

| kind | code | body |
|------|------|------|
| `ASSIGNMENT` | 3 | the assignment's bytes, below |
| `NONE_YET` | 4 | nothing |
| `NOT_LEADER` | 5 | nothing |
| `SESSION` | 6 | nonce u64, session u64 |
| `REFUSED` | 7 | nothing |
| `RENEWED` | 10 | session u64, sequence u64, confirmed ago u64 |
| `STALE` | 11 | session u64, sequence u64 |
| `RELEASED` | 13 | session u64, sequence u64 |
| `PENDING` | 14 | session u64, sequence u64, confirmed ago u64 |
| `ANNOUNCED` | 16 | session u64, sequence u64 |

`RENEWED` grants a lease over the shards the follower owns in the epoch it named. `PENDING` comes from a leader still
catching up after an election: an unbroken lease continues over the shards it already covered, and a lapsed one is not
revived. `STALE` means the follower must fetch before its lease can be extended, or, for a `RELEASE`, try again later.

*Confirmed ago* is how many nanoseconds before answering the leader's own leadership was last confirmed by a quorum.
The follower shortens its lease by that much, so no follower's lease outlasts its leader's.

## The assignment

What the leader serves to `FETCH` and a node answers to `HELD`:

| offset | size | field |
|-------:|-----:|-------|
| 0 | 4 | magic `SHRD` |
| 4 | 1 | format version, 1 |
| 5 | 1 | handover: 1 `FENCED`, 2 `ACKNOWLEDGED` |
| 6 | 4 | lease in milliseconds, u32; 0 with `FENCED` |
| 10 | 8 | term |
| 18 | 8 | version |
| 26 | 4 | shard count |
| 30 | 2 | member count |
| 32 | | per member: id u16, weight u16, zone length u8, then the zone in UTF-8 |
| | | per shard: owner u16, releasing u16, standby count u8, then a u16 per standby |

`0xFFFF` stands for nobody, which is why a node id goes up to 65,534. A shard has an owner or a node releasing it,
never both. The members are listed by ascending id, with the weight and zone the leader placed them with, so a new
leader starts from those rather than reshuffling while it waits to hear from every node.

A decoded assignment goes through the same checks as one the leader computed: bytes from the network are not trusted,
even signed.

## Over HTTP

`JdkHttpTransport` sends each request as `POST /shardos`, the signed bytes as an `application/octet-stream` body, and
reads the signed answer from a `200` response. Any other status fails the request, which the sender retries on its own
schedule.

A request body over 64 KiB is refused with `413` before it is checked, because its size is the one thing an
unauthenticated sender controls. An answer may reach 16 MiB, well above the largest assignment (65,536 shards with 15
standbys each is about 2.3 MB), and is read in full before its tag can be checked, so it is bounded too. Both limits,
and the 5s request and 2s connect timeouts, are settings on the builder.
