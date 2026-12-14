import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** TC-003: 서비스 객체와 연결을 다시 생성해도 작업 상태가 유지되는 파일 기반 저장소. */
public final class PersistentTaskRepository implements AutoCloseable {
    private final Connection connection;

    public PersistentTaskRepository(Path database) throws SQLException {
        connection = DriverManager.getConnection("jdbc:h2:file:" + database.toAbsolutePath());
        try (var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS tasks (
                        task_id VARCHAR(36) PRIMARY KEY,
                        task_state VARCHAR(20) NOT NULL,
                        delivery_state VARCHAR(20) NOT NULL,
                        result_text CLOB
                    )
                    """);
        }
    }

    public synchronized void insert(UUID taskId) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO tasks VALUES (?, 'RUNNING', 'NOT_DELIVERED', NULL)")) {
            statement.setString(1, taskId.toString());
            statement.executeUpdate();
        }
    }

    public synchronized PollingTaskService.TaskStatus find(UUID taskId) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT * FROM tasks WHERE task_id = ?")) {
            statement.setString(1, taskId.toString());
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? read(rows) : null;
            }
        }
    }

    public synchronized List<PollingTaskService.TaskStatus> findRunning() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT * FROM tasks WHERE task_state = 'RUNNING' ORDER BY task_id");
             ResultSet rows = statement.executeQuery()) {
            List<PollingTaskService.TaskStatus> tasks = new ArrayList<>();
            while (rows.next()) {
                tasks.add(read(rows));
            }
            return tasks;
        }
    }

    public synchronized void save(PollingTaskService.TaskStatus task) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                UPDATE tasks SET task_state = ?, delivery_state = ?, result_text = ?
                WHERE task_id = ?
                """)) {
            statement.setString(1, task.state().name());
            statement.setString(2, task.deliveryState().name());
            statement.setString(3, task.result());
            statement.setString(4, task.taskId().toString());
            if (statement.executeUpdate() != 1) {
                throw new SQLException("저장할 작업이 존재하지 않는다: " + task.taskId());
            }
        }
    }

    private static PollingTaskService.TaskStatus read(ResultSet rows) throws SQLException {
        return new PollingTaskService.TaskStatus(UUID.fromString(rows.getString("task_id")),
                PollingTaskService.State.valueOf(rows.getString("task_state")),
                PollingTaskService.DeliveryState.valueOf(rows.getString("delivery_state")),
                rows.getString("result_text"));
    }

    @Override
    public synchronized void close() throws SQLException {
        connection.close();
    }
}
