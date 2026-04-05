package de.ddm.actors.profiling;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.Terminated;
import akka.actor.typed.javadsl.AbstractBehavior;
import akka.actor.typed.javadsl.ActorContext;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.Receive;
import akka.actor.typed.receptionist.Receptionist;
import akka.actor.typed.receptionist.ServiceKey;
import de.ddm.actors.patterns.LargeMessageProxy;
import de.ddm.actors.patterns.Reaper;
import de.ddm.serialization.AkkaSerializable;
import de.ddm.singletons.InputConfigurationSingleton;
import de.ddm.singletons.SystemConfigurationSingleton;
import de.ddm.structures.InclusionDependency;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.io.File;
import java.math.BigInteger;
import java.util.*;

public class DependencyMiner extends AbstractBehavior<DependencyMiner.Message> {

	////////////////////
	// Actor Messages //
	////////////////////

	public interface Message extends AkkaSerializable, LargeMessageProxy.LargeMessage {}

	@NoArgsConstructor
	public static class StartMessage implements Message {
		private static final long serialVersionUID = -1963913294517850454L;
	}

	@Getter
	@NoArgsConstructor
	@AllArgsConstructor
	public static class HeaderMessage implements Message {
		private static final long serialVersionUID = -5322425954432915838L;
		int id;
		String[] header;
	}

	@Getter
	@NoArgsConstructor
	@AllArgsConstructor
	public static class BatchMessage implements Message {
		private static final long serialVersionUID = 4591192372652568030L;
		int id;
		List<String[]> batch;
	}

	@Getter
	@NoArgsConstructor
	@AllArgsConstructor
	public static class RegistrationMessage implements Message {
		private static final long serialVersionUID = -4025238529984914107L;
		ActorRef<DependencyWorker.Message> dependencyWorker;
		ActorRef<LargeMessageProxy.Message> largeMessageProxy;
	}

	@Getter
	@NoArgsConstructor
	@AllArgsConstructor
	public static class CompletionMessage implements Message {
		private static final long serialVersionUID = -7642425159675583598L;
		ActorRef<DependencyWorker.Message> dependencyWorker;
		boolean[][] result;
	}

	@NoArgsConstructor
	public static class ShutdownMessage implements Message {}

	////////////////////////
	// Actor Construction //
	////////////////////////

	public static final String DEFAULT_NAME = "dependencyMiner";

	// Changes here because changed the default message to be LargeMessageProxy.LargeMessage
	public static final ServiceKey<Message> dependencyMinerService = ServiceKey.create(DependencyMiner.Message.class, DEFAULT_NAME + "Service");

	public static Behavior<Message> create() {
		return Behaviors.setup(DependencyMiner::new);
	}

	private DependencyMiner(ActorContext<Message> context) {
		super(context);

		// Adding Reaper to watch the DependencyMiner actor
		Reaper.watchWithDefaultReaper(this.getContext().getSelf());

		this.discoverNaryDependencies = SystemConfigurationSingleton.get().isHardMode();
		this.inputFiles = InputConfigurationSingleton.get().getInputFiles();
		this.headerLines = new String[this.inputFiles.length][];

		this.inputReaders = new ArrayList<>(inputFiles.length);
		for (int id = 0; id < this.inputFiles.length; id++)
			this.inputReaders.add(context.spawn(InputReader.create(id, this.inputFiles[id]), InputReader.DEFAULT_NAME + "_" + id));
		this.resultCollector = context.spawn(ResultCollector.create(), ResultCollector.DEFAULT_NAME);
		this.largeMessageProxy = this.getContext().spawn(LargeMessageProxy.create(this.getContext().getSelf().unsafeUpcast(), false), LargeMessageProxy.DEFAULT_NAME);

		this.dependencyWorkers = new ArrayList<>();
		this.availableWorkers = new ArrayList<>();
		this.headersProcessed = new boolean[this.inputFiles.length];
		this.filesCompleted = new boolean[inputFiles.length];
		this.ColumnOffsets = new int[this.inputFiles.length];
		this.workerProxies = new HashMap<>();
		this.valueMapping = new HashMap<>();

		context.getSystem().receptionist().tell(Receptionist.register(dependencyMinerService, context.getSelf()));
	}

	/////////////////
	// Actor State //
	/////////////////

	private int BATCHSIZE = 1000;
	private long lastBatchTime = System.currentTimeMillis();
	private static final long TIME_LIMIT = 1000; // Milliseconds to adjust batch size
	private static final int MIN_BATCH_SIZE = 100;
	private static final int MAX_BATCH_SIZE = 2000;

	private long startTime;

	private final boolean discoverNaryDependencies;
	private final File[] inputFiles;
	private final String[][] headerLines;

	private final List<ActorRef<InputReader.Message>> inputReaders;
	private final ActorRef<ResultCollector.Message> resultCollector;
	private final ActorRef<LargeMessageProxy.Message> largeMessageProxy;

	private final List<ActorRef<DependencyWorker.Message>> dependencyWorkers;

	private final HashMap<String, BigInteger> valueMapping;
	private final boolean[] filesCompleted;
	private final int[] ColumnOffsets;
	private final boolean[] headersProcessed;
	private int totalColumns = 0;
	private boolean[][] result;
	private Iterator<BigInteger> valueIterator;
	private final List<ActorRef<DependencyWorker.Message>> availableWorkers;
	private final HashMap<ActorRef<DependencyWorker.Message>, ActorRef<LargeMessageProxy.Message>> workerProxies;
	////////////////////
	// Actor Behavior //
	////////////////////

	@Override
	public Receive<Message> createReceive() {
		return newReceiveBuilder()
				.onMessage(StartMessage.class, this::handle)
				.onMessage(BatchMessage.class, this::handle)
				.onMessage(HeaderMessage.class, this::handle)
				.onMessage(RegistrationMessage.class, this::handle)
				.onMessage(CompletionMessage.class, this::handle)
				.onSignal(Terminated.class, this::handle)
				.onMessage(ShutdownMessage.class, this::handle)
				.build();
	}

	private Behavior<Message> handle(StartMessage message) {
		this.getContext().getLog().info("Starting IND discovery.");
		for (ActorRef<InputReader.Message> inputReader : this.inputReaders)
			inputReader.tell(new InputReader.ReadHeaderMessage(this.getContext().getSelf()));
		this.startTime = System.currentTimeMillis();
		return this;
	}

	private Behavior<Message> handle(HeaderMessage message) {
		this.headerLines[message.getId()] = message.getHeader();
		int id = message.getId();
		int shift = message.getHeader().length;
		this.totalColumns += shift;

		for (int i = id + 1; i < this.ColumnOffsets.length; i++) {
			ColumnOffsets[i] += shift;
		}

		this.headersProcessed[id] = true;
		this.getContext().getLog().info("end reading header for File {}.", id);
		for (boolean b : this.headersProcessed)
			if (!b) return this;

		// Setting up result matrix depending on the total columns
		this.getContext().getLog().info("All headers have been read.");
		this.result = new boolean[this.totalColumns][this.totalColumns];
		for (int i = 0; i < this.totalColumns; i++)
			for (int j = 0; j < this.totalColumns; j++)
				this.result[i][j] = true;

		// Starting to read the batches from the input readers
		for (ActorRef<InputReader.Message> inputReader : this.inputReaders) {
			inputReader.tell(new InputReader.ReadBatchMessage(this.getContext().getSelf(), this.BATCHSIZE));
		}
		return this;
	}

	private int findFileIndex(int columnId) {
		for (int fileIndex = 0; fileIndex < this.inputFiles.length - 1; fileIndex++) {
			if (this.ColumnOffsets[fileIndex + 1] > columnId)
				return fileIndex;
		}
		return this.inputFiles.length - 1;
	}

	private Behavior<Message> handle(BatchMessage message) {
		int fileIndex = message.getId();
		List<String[]> batch = message.getBatch();

		long currentTime = System.currentTimeMillis();
		long batchTime = currentTime - lastBatchTime;

		// Adjust batch size based on time taken to process previous batch
		if (batchTime > TIME_LIMIT && BATCHSIZE > MIN_BATCH_SIZE) {
			BATCHSIZE -= 100;  // Reduce batch size if processing takes too long
			this.getContext().getLog().info("Adjusting batch size down to {}", BATCHSIZE);
		} else if (batchTime < TIME_LIMIT && BATCHSIZE < MAX_BATCH_SIZE) {
			BATCHSIZE += 100;  // Increase batch size if processing is fast
			this.getContext().getLog().info("Adjusting batch size up to {}", BATCHSIZE);
		}

		// Log the batch processing time
		this.getContext().getLog().info("Processed batch {} in {} ms.", fileIndex, batchTime);

		// Update the last batch processing time
		lastBatchTime = currentTime;  

		if (batch.isEmpty()) {
			this.filesCompleted[fileIndex] = true;

			// Check if all files have been batched successfully, if No, then continue
			for (boolean isComplete : this.filesCompleted) {
				if (!isComplete) return this;
			}

			this.valueIterator = this.valueMapping.values().iterator();
			this.getContext().getLog().info("Input reading completed after {}ms.", System.currentTimeMillis() - this.startTime);

			while (!this.availableWorkers.isEmpty()) {
				if (!this.valueIterator.hasNext())
					break;
				ActorRef<DependencyWorker.Message> worker = this.availableWorkers.remove(0);
				this.dependencyWorkers.add(worker);
				this.submitTaskToWorker(worker);
			}
			return this;
		}

		// Process batch...
		for (String[] dataRow: batch) {
			for (int i = 0; i < this.headerLines[fileIndex].length; i++) {
				BigInteger representation = BigInteger.ONE.shiftLeft(this.ColumnOffsets[fileIndex] + i);
				this.valueMapping.merge(dataRow[i], representation, (v1, v2) -> v1.or(v2));
			}
		}

		this.inputReaders.get(message.getId()).tell(new InputReader.ReadBatchMessage(this.getContext().getSelf(), BATCHSIZE));
		return this;
	}

	private void submitTaskToWorker(ActorRef<DependencyWorker.Message> dependencyWorker) {
		if (!this.valueIterator.hasNext())
			return;

		List<BigInteger> workerBatch = new ArrayList<>();
		for (int i = 0; i < this.BATCHSIZE; i++) {
			if (!this.valueIterator.hasNext())
				break;
			workerBatch.add(this.valueIterator.next());
		}

		this.largeMessageProxy.tell(new LargeMessageProxy.SendMessage(new DependencyWorker.TaskMessage(this.largeMessageProxy, workerBatch, this.totalColumns), this.workerProxies.get(dependencyWorker)));
		this.getContext().getLog().info("Task assigned to worker {}.", dependencyWorker);
	}

	private Behavior<Message> handle(RegistrationMessage message) {
		ActorRef<DependencyWorker.Message> dependencyWorker = message.getDependencyWorker();
		if (!this.dependencyWorkers.contains(dependencyWorker) && !this.availableWorkers.contains(dependencyWorker)) {
			this.workerProxies.put(dependencyWorker, message.getLargeMessageProxy());
			if (this.valueIterator == null || !this.valueIterator.hasNext()) {
				this.availableWorkers.add(dependencyWorker);
				this.getContext().getLog().info("Worker {} is idle.", dependencyWorker);
			} else {
				this.submitTaskToWorker(dependencyWorker);
				this.dependencyWorkers.add(dependencyWorker);
			}
		}
		return this;
	}

	private Behavior<Message> handle(CompletionMessage message) {
		boolean[][] workerResult = message.getResult();
		ActorRef<DependencyWorker.Message> dependencyWorker = message.getDependencyWorker();
		for (int i = 0; i < this.totalColumns; i++) {
			for (int j = 0; j < this.totalColumns; j++) {
				this.result[i][j] = this.result[i][j] && workerResult[i][j];
			}
		}

		if (!this.valueIterator.hasNext()) {
			this.dependencyWorkers.remove(dependencyWorker);
			this.availableWorkers.add(dependencyWorker);
			if (this.dependencyWorkers.size() == 0) {
				this.end();
			}
		} else {
			this.submitTaskToWorker(dependencyWorker);
		}
		return this;
	}

	private void end() {
		List<InclusionDependency> dependencies = new ArrayList<>();
		for (int i = 0; i < this.totalColumns; i++) {
			for (int j = 0; j < this.totalColumns; j++) {
				if (i == j) continue;
				if (!this.result[i][j]) continue;
				int fileIdI = this.findFileIndex(i);
				int fileIdJ = this.findFileIndex(j);
				int columnIdI = i - this.ColumnOffsets[fileIdI];
				int columnIdJ = j - this.ColumnOffsets[fileIdJ];
				dependencies.add(new InclusionDependency(this.inputFiles[fileIdI], new String[]{this.headerLines[fileIdI][columnIdI]}, this.inputFiles[fileIdJ], new String[]{this.headerLines[fileIdJ][columnIdJ]}));
			}
		}
		this.resultCollector.tell(new ResultCollector.ResultMessage(dependencies));
		this.resultCollector.tell(new ResultCollector.FinalizeMessage());
		long discoveryTime = System.currentTimeMillis() - this.startTime;
		this.getContext().getLog().info("Finished mining within {} ms!", discoveryTime);
	}

	private Behavior<Message> handle(Terminated signal) {
		this.getContext().getLog().error("Watched Worker terminated. This is unhandled.");
		return this;
	}

	private Behavior<Message> handle(ShutdownMessage message) {
		this.getContext().getLog().info("Shutting down DependencyMiner.");
		this.resultCollector.tell(new ResultCollector.FinalizeMessage());
		return Behaviors.stopped();
	}
}