import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public class OrderProcessor {

    public static void main(String[] args) {
        OrderProcessingService service = new OrderProcessingService();

        // Создание тестовых заказов
        List<Order> orders = Arrays.asList(
                new Order("ORD001", "PROD001", 2, "customer1@example.com"),
                new Order("ORD002", "PROD002", 10, "customer2@example.com"),
                new Order("ORD003", "PROD003", 5, "customer3@example.com"),
                new Order("ORD004", "PROD004", 1, "customer4@example.com"),
                new Order("ORD005", "PROD005", 3, "customer5@example.com"),
                new Order("ORD006", "PROD999", 1, "customer6@example.com"), // Несуществующий товар
                new Order("ORD007", "PROD001", 100, "customer7@example.com") // Недостаточно на складе
        );

        try {
            // Параллельная обработка заказов
            CompletableFuture<List<OrderResult>> resultsFuture =
                    service.processMultipleOrders(orders);

            // Ожидаем завершения
            List<OrderResult> results = resultsFuture.join();

            // Выводим итоговые результаты
            printResults(results);
        } finally {
            service.shutdown();
        }
    }

    private static void printResults(List<OrderResult> results) {
        System.out.println("\n╔══════════════════════════════════════════════╗");
        System.out.println("║ ИТОГОВЫЕ РЕЗУЛЬТАТЫ                         ║");
        System.out.println("╚══════════════════════════════════════════════╝\n");

        System.out.println("Успешные заказы:");
        results.stream()
                .filter(OrderResult::isSuccess)
                .forEach(r -> System.out.printf("✓ %s - %.2f₸ - %s%n",
                        r.getOrderId(), r.getTotalAmount(), r.getMessage()));

        System.out.println("\nНеуспешные заказы:");
        results.stream()
                .filter(r -> !r.isSuccess())
                .forEach(r -> System.out.printf("✗ %s - %s%n",
                        r.getOrderId(), r.getMessage()));

        long successCount = results.stream()
                .filter(OrderResult::isSuccess)
                .count();
        long failureCount = results.size() - successCount;

        double totalAmount = results.stream()
                .filter(OrderResult::isSuccess)
                .mapToDouble(OrderResult::getTotalAmount)
                .sum();

        System.out.println("═══════════════════════════════════════════════");
        System.out.println("СТАТИСТИКА:");
        System.out.printf("Всего заказов: %d%n", results.size());
        System.out.printf("Успешных: %d (%.1f%%)%n",
                successCount,
                results.isEmpty() ? 0.0 : successCount * 100.0 / results.size());
        System.out.printf("Неуспешных: %d (%.1f%%)%n",
                failureCount,
                results.isEmpty() ? 0.0 : failureCount * 100.0 / results.size());
        System.out.printf("Общая сумма: %.2f₸%n", totalAmount);
        System.out.println("═══════════════════════════════════════════════");
    }
}
