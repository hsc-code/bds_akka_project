package de.ddm.actors.profiling;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.AbstractBehavior;
import akka.actor.typed.javadsl.ActorContext;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.Receive;
import akka.actor.typed.receptionist.Receptionist;
import de.ddm.actors.patterns.LargeMessageProxy;
import de.ddm.actors.patterns.Reaper;
import de.ddm.serialization.AkkaSerializable;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.math.BigInteger;
import java.util.List;
import java.util.Set;

public class DependencyWorker extends AbstractBehavior<DependencyWorker.Message> {

	////////////////////
	// Actor Messages //
	////////////////////

	public interface Message extends AkkaSerializable, LargeMessageProxy.LargeMessage {}

	@Getter
	@NoArgsConstructor
	@AllArgsConstructor
	public static class ReceptionistListingMessage implements Message {
		private static final long serialVersionUID = -5246338806092216222L;
		Receptionist.Listing listing;
	}

	@Getter
	@NoArgsConstructor
	@AllArgsConstructor
	public static class TaskMessage implements Message {
		private static final long serialVersionUID = -4667745204456518160L;
		ActorRef<LargeMessageProxy.Message> dependencyMinerLargeMessageProxy;

		// Adding in Batch size and total columns to the TaskMessage
		List<BigInteger> batch;
		int totalColumns;
	}

	@Getter
	@NoArgsConstructor
	public static class ShutdownMessage implements Message {}

	////////////////////////
	// Actor Construction //
	////////////////////////

	public static final String DEFAULT_NAME = "dependencyWorker";

	public static Behavior<Message> create() {
		return Behaviors.setup(DependencyWorker::new);
	}

	private DependencyWorker(ActorContext<Message> context) {
		super(context);

		// Adding Reaper to watch the DependencyWorker actor
		Reaper.watchWithDefaultReaper(this.getContext().getSelf());
		final ActorRef<Receptionist.Listing> listingResponseAdapter = context.messageAdapter(Receptionist.Listing.class, ReceptionistListingMessage::new);
		context.getSystem().receptionist().tell(Receptionist.subscribe(DependencyMiner.dependencyMinerService, listingResponseAdapter));

		this.largeMessageProxy = this.getContext().spawn(LargeMessageProxy.create(this.getContext().getSelf().unsafeUpcast(), false), LargeMessageProxy.DEFAULT_NAME);
	}

	/////////////////
	// Actor State //
	/////////////////

	private final ActorRef<LargeMessageProxy.Message> largeMessageProxy;

	////////////////////
	// Actor Behavior //
	////////////////////

	@Override
	public Receive<Message> createReceive() {
		return newReceiveBuilder()
				.onMessage(ReceptionistListingMessage.class, this::handle)
				.onMessage(TaskMessage.class, this::handle)
				.onMessage(ShutdownMessage.class, this::handle)
				.build();
	}

	private Behavior<Message> handle(ReceptionistListingMessage message) {
		Set<ActorRef<DependencyMiner.Message>> dependencyMiners = message.getListing().getServiceInstances(DependencyMiner.dependencyMinerService);
		for (ActorRef<DependencyMiner.Message> dependencyMiner : dependencyMiners) {
			this.getContext().getLog().info("Registering with DependencyMiner {}.", dependencyMiner);
			dependencyMiner.tell(new DependencyMiner.RegistrationMessage(this.getContext().getSelf(), this.largeMessageProxy));
		}
		return this;
	}

	private Behavior<Message> handle(TaskMessage message) {
		int numColumns = message.getTotalColumns();
		boolean[][] result = new boolean[numColumns][numColumns];
		for (int i = 0; i < numColumns; i++) {
			for (int j = 0; j < numColumns; j++) {
				if (i == j) continue;
				boolean allMatch = true;
				for (BigInteger value : message.getBatch()) {
					boolean[] bits = new boolean[numColumns];
					for (int k = 0; k < numColumns; k++)
						bits[k] = value.testBit(k);
					if (bits[i] && !bits[j]) {
						allMatch = false;
						break;
					}
				}
				result[i][j] = allMatch;
			}
		}
		this.largeMessageProxy.tell(new LargeMessageProxy.SendMessage(new DependencyMiner.CompletionMessage(this.getContext().getSelf(), result), message.getDependencyMinerLargeMessageProxy()));
		return this;
	}

	private Behavior<Message> handle(ShutdownMessage message) {
		this.getContext().getLog().info("Shutting down DependencyWorker actor.");
		return Behaviors.stopped();
	}
}
