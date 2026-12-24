# lamport-gateway

Routes requests between the applications connected to a node, whatever protocol they speak.

`Commands` is the command bus of one node. Handlers connect, subscribe to command names, and say how many commands they will take. A dispatched command goes to one handler: its routing key picks the same handler every time, weighted by the load factor each handler gave, and it waits there, by priority, until the handler has a permit for it. The sender gets the handler's answer, or learns that nobody handles the command or that the handler left.

The command bus also knows the handlers connected to the other nodes, once it is told of them (`know`), and every node picks the same handler for a key. A command for a handler elsewhere is handed back to be sent to that node, whose bus gives it to the handler that was picked and to no other (`deliver`). `proto/gateway.proto` is what the nodes say to each other for that; a frontend serves it and calls it.

`Queries` is the query bus of one node. A query goes to one handler of each application subscribed to its name, or to one handler in all when it asks for one result, and waits there, by priority, for a permit. The sender reads the handlers' responses until each handler has completed the query. A failure is kept back until then, and dropped when a handler answers after it. A handler may send a number of responses to a query, and more as the sender takes them. A subscription query is told to every handler of its name, and what they send for it costs the subscriber a permit each.

The query bus knows the handlers on other nodes as well. For one it chooses there it connects a `Relay`, a handler that takes part in that one query, and the frontend carries what passes between the relay and the handler's node, whose bus takes it in with `deliver` or `deliver_subscription`. The sender's node counts what the sender allows and keeps failures back; the handler's node counts the handler's permits.

Both buses hold everything in memory and know no wire type: a frontend gives them its own types for requests and answers.
