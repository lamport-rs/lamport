# lamport-eventstore

The event store service: every write goes through it so open streams learn that their context changed. Where two or more streams on a node follow one context, it reads what other nodes stored once for all of them (`sharing`).

It also says what a stored body holds (`record`, generated from `proto/record.proto`): the record of a tagged event and of a keyed snapshot, which every frontend writes and reads whatever protocol its clients speak.

It is also where a node takes part in the leadership of contexts (`Leaders`): it stands for election to every context nobody leads, on a database session of its own, and keeps a cache of who leads what, which the frontend consults to make a write here or send it on. Nodes that lead more than their share of the contexts hand some over, so the leaders are spread over the nodes.
