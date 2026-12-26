package WebhookFlightRecorder;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(
        classes = Application.class,
        webEnvironment = SpringBootTest.WebEnvironment.MOCK
)
class ApplicationTests {

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private ApplicationContext context;

    @Test
    void applicationLoadsWithTestDatabaseAndSchedulingDisabled() {
        String database = jdbc.queryForObject(
                "SELECT current_database()",
                String.class
        );

        assertEquals("webhook_recorder_test", database);

        assertTrue(
                context.getBeansOfType(SchedulingConfig.class).isEmpty(),
                "Background scheduling must be disabled during tests"
        );

        assertEquals(
                1,
                context.getBeansOfType(DeliveryWorker.class).size(),
                "The application should still load its delivery worker"
        );
    }
}