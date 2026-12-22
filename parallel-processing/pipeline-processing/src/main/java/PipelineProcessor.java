import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

public class PipelineProcessor {
    private final int firstStageWorkers;
    private final int secondStageWorkers;
    private final int queueCapacity;

    public PipelineProcessor(int firstStageWorkers, int secondStageWorkers, int queueCapacity) {
        if (firstStageWorkers < 1 || secondStageWorkers < 1 || queueCapacity < 1) {
            throw new IllegalArgumentException("Worker 수와 Queue 용량은 양수여야 한다");
        }
        this.firstStageWorkers = firstStageWorkers;
        this.secondStageWorkers = secondStageWorkers;
        this.queueCapacity = queueCapacity;
    }

    // 유한한 작업 묶음을 처리하며, 반환 결과의 작업 간 순서는 보장하지 않는다.
    public <I, M, O> List<O> process(
            List<I> requests, Function<I, M> firstStage, Function<M, O> secondStage
    ) throws InterruptedException, ExecutionException {
        List<I> inputs = List.copyOf(requests);
        BlockingQueue<M> queue = createQueue(queueCapacity);
        ConcurrentLinkedQueue<O> results = new ConcurrentLinkedQueue<>();
        // 진행 상황
        AtomicInteger nextInput = new AtomicInteger();
        AtomicInteger nextOutput = new AtomicInteger();
        ExecutorService firstExecutor = Executors.newFixedThreadPool(firstStageWorkers); // 2
        ExecutorService secondExecutor = Executors.newFixedThreadPool(secondStageWorkers); // 3
        
        try {
            List<Future<?>> producers = new ArrayList<>();
            List<Future<?>> consumers = new ArrayList<>();
            // 두번째 작업을 정의함.
            for (int worker = 0; worker < secondStageWorkers; worker++) {
                consumers.add(secondExecutor.submit(() -> {
                    // 작업
                    while (nextOutput.getAndIncrement() < inputs.size()) {
                        // secondStage.apply(queue.take()) -> new Result(intermediate.taskId(), value);
                        results.add(secondStage.apply(queue.take()));
                    }
                    return null;
                }));
            }
            // 첫번째 작업을 정의함. 
            for (int worker = 0; worker < firstStageWorkers; worker++) {
                producers.add(firstExecutor.submit(() -> {
                    int index;
                    while ((index = nextInput.getAndIncrement()) < inputs.size()) {
                        // 작업
                        // firstStage.apply(inputs.get(index)) -> return new Intermediate(task.id(), value);
                        queue.put(firstStage.apply(inputs.get(index)));
                    }
                    return null;
                }));
            }
            for (Future<?> producer : producers) {
                producer.get();
            }
            for (Future<?> consumer : consumers) {
                consumer.get();
            }
            return List.copyOf(results);
        } finally {
            firstExecutor.shutdownNow();
            secondExecutor.shutdownNow();
        }
    }

    // 실제 Queue의 삽입/추출을 테스트에서 관측하기 위한 생성 지점.
    <T> BlockingQueue<T> createQueue(int capacity) {
        return new ArrayBlockingQueue<>(capacity);
    }
}
