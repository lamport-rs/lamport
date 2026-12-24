# lamport-gateway

Routes requests between the applications connected to a node, whatever protocol they speak.

`Commands` is the command bus of one node. Handlers connect, subscribe to command names, and say how many commands they will take. A dispatched command goes to one handler: its routing key picks the same handler every time, weighted by the load factor each handler gave, and it waits there, by priority, until the handler has a permit for it. The sender gets the handler's answer, or learns that nobody handles the command or that the handler left.

The bus holds everything in memory and knows no wire type: a frontend gives it its own command and answer types.
