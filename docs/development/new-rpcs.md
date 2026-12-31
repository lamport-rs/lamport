# Adding new RPCs

Follow these steps to add an RPC to the [protocol](../architecture/protocol.md):

1. **Contract**: add the RPC to the package of its subject in `proto/`. For a new subject, create a new package and
   service. `buf lint` checks the files.
2. **Node role**: declare which [node role](../architecture/node-roles.md) processes the call, or that all nodes process
   it.
3. **Access**: declare the required role and its scope. Without a declaration, the server rejects the call.
4. **Limits**: before the request is decoded, count the entries of every repeated field and reject a request that
   exceeds the limit. Add a setting for each new limit. See [Flow control](../architecture/flow-control.md).
5. **Outcomes and failures**: return expected outcomes in the reply. Assign each failure a reason from the contract.
6. **Leader**: send writes through leader [forwarding](../architecture/leadership.md#forwarding), and make them safe to
   retry.
7. **Audit log**: write an entry if the RPC changes the configuration of the system, such as a context, a
   subscription or leadership.
8. **Metrics**: record the count and duration of the call. A test reads the RPCs from the contract and fails if an RPC
   has no metrics.
9. **Tests**: write unit tests for the logic and a server test for all behavior visible to clients. Test each limit at
   its maximum and just above it.
10. **JSON API**: add the same operation to the JSON API if it is an administrative operation.
