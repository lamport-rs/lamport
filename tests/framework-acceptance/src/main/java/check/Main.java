package check;

import org.axonframework.axonserver.connector.AxonServerConfiguration;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.configuration.EventSourcingConfigurer;
import org.axonframework.messaging.commandhandling.CommandBus;
import org.axonframework.messaging.commandhandling.GenericCommandMessage;
import org.axonframework.messaging.commandhandling.GenericCommandResultMessage;
import org.axonframework.messaging.commandhandling.configuration.CommandHandlingModule;
import org.axonframework.messaging.core.GenericMessage;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.eventhandling.gateway.EventAppender;

import java.util.concurrent.TimeUnit;

/**
 * An Axon Framework application with nothing configured but the server's address.
 * <p>
 * {@code handle} runs a command handler that appends one event. {@code handle-and-stop} runs
 * the same handler and halts the process once the event is stored, before the command is
 * answered. {@code send <id>} sends the command under the identifier given and prints its
 * answer.
 */
public class Main {

    public record Placed(String order) {
    }

    static final QualifiedName PLACE = new QualifiedName("check.Place");

    public static void main(String[] args) throws Exception {
        String mode = args[0];
        EventSourcingConfigurer configurer = EventSourcingConfigurer.create();
        configurer.componentRegistry(registry -> registry.registerComponent(AxonServerConfiguration.class, c -> {
            AxonServerConfiguration server = new AxonServerConfiguration();
            server.setServers(System.getProperty("servers", "localhost:8124"));
            server.setComponentName("framework-acceptance-" + mode);
            return server;
        }));
        if (mode.startsWith("handle")) {
            boolean stop = mode.equals("handle-and-stop");
            configurer.registerCommandHandlingModule(CommandHandlingModule.named("check").commandHandlers()
                    .commandHandler(PLACE, (command, context) -> {
                        System.out.println("HANDLING " + command.identifier());
                        EventAppender.forContext(context).append(new Placed(command.identifier()));
                        if (stop) {
                            context.runOnAfterCommit(c -> {
                                System.out.println("STOPPING after the append of " + command.identifier());
                                Runtime.getRuntime().halt(3);
                            });
                        }
                        return MessageStream.just(
                                new GenericCommandResultMessage(new MessageType("check.Result"), "placed"));
                    }));
            configurer.start();
            System.out.println("READY");
            Thread.currentThread().join();
        } else {
            AxonConfiguration configuration = configurer.start();
            var command = new GenericCommandMessage(
                    new GenericMessage(args[1], new MessageType(PLACE), "an order", Metadata.emptyInstance()));
            try {
                var result = configuration.getComponent(CommandBus.class).dispatch(command, null)
                        .get(20, TimeUnit.SECONDS);
                Object payload = result == null ? null : result.payload();
                System.out.println("ANSWER " + args[1] + " payload="
                        + (payload instanceof byte[] bytes ? new String(bytes) : payload));
            } catch (Exception e) {
                System.out.println("FAILED " + args[1] + " " + e);
            }
            configuration.shutdown();
            System.exit(0);
        }
    }
}
