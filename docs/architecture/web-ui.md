# Web UI

The web UI displays the nodes, contexts, events, subscriptions and handlers of a cluster.

| Deployment | Use |
| --- | --- |
| Embedded in a node, on its HTTP port | No separate process for the UI |
| Separate process (`lamport-ui`) that forwards API calls to the nodes | Isolation of the UI from the nodes |

## Data

The UI uses only the JSON API under `/api/v1`. The separate process can be configured with several nodes. It uses one
node and switches to the next node if the current node is unreachable.

## Sign-in

The UI server signs users in at the identity provider with the authorization code flow and PKCE, and passes the token to
the page. The page sends the token to the node, which authorizes each call. The UI performs no authorization.

A node that serves the UI with sign-in must be configured to verify identity provider tokens. Otherwise, the node
doesn't start.

## Design decisions

### No build step

- **Benefit**: the source files are embedded in the binary unchanged, and a build requires neither Node.js nor npm
  packages.
- **Cost**: the UI can't use TypeScript, or a framework that requires a build step.

### No access rules in the UI

- **Benefit**: access rules are defined in one place.
- **Cost**: the UI displays actions that the user isn't allowed to perform.

### Content security policy without inline code

- **Reason**: the browser loads scripts and styles only from the UI server, so injected markup can't execute.

## Related reading

- [Security](./security.md)
