<div align="center">

# Lamport

</div>

## Introduction

Lamport is an event store and messaging server for
[CQRS](https://martinfowler.com/bliki/CQRS.html) and
[event-sourced](https://martinfowler.com/eaaDev/EventSourcing.html) applications, built on PostgreSQL.

- **Event store**: append events, read them back, and subscribe to new ones
- **Dynamic Consistency Boundary ([DCB](https://dcb.events))**: each append names the events its decision
  depends on, and is refused if a new one has been stored since
- **Messaging**: commands and queries with
  [location transparency](https://www.reactivemanifesto.org/glossary#Location-Transparency). A module of a
  [modular monolith](https://www.kamilgrzybek.com/blog/posts/modular-monolith-primer) can become a service
  without changes to its callers

## Contributing

Helpful links to get started:

- [Report a bug or propose a feature](https://github.com/lamport-rs/lamport/issues/new/choose)
- [Build and test the server](CONTRIBUTING.md#build-and-test)
- [Open a pull request](CONTRIBUTING.md#from-a-branch-to-main)

## License

[Functional Source License 1.1, MIT Future License](LICENSE.md) (`FSL-1.1-MIT`). You may use, change and
share it for any purpose except offering it to others as a competing commercial product or service. Each
version also becomes available under the MIT license 2 years after it is made available.

The files in [`proto/`](proto) are under the [MIT license](proto/LICENSE) instead, so a client can ship these files,
and the code generated from them, under MIT terms.

## Why the name Lamport?

Named in honor of Dr. [Leslie Lamport](https://en.wikipedia.org/wiki/Leslie_Lamport), whose paper
[Time, Clocks, and the Ordering of Events in a Distributed
System](https://lamport.azurewebsites.net/pubs/time-clocks.pdf) orders events by what happened before what.

<sub>Leslie Lamport is not affiliated with the project and has not endorsed it.</sub>
