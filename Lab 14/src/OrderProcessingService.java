import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

public class OrderProcessingService {

    private ExecutorService executor;
    private Map<String, Product> inventory;
    private Random random;

    public OrderProcessingService() {
        this.executor = Executors.newFixedThreadPool(10);
        this.inventory = initializeInventory();
        this.random = new Random();
    }

    private Map<String, Product> initializeInventory() {
        Map<String, Product> inv = new HashMap<>();
        inv.put("PROD001", new Product("PROD001", "Ноутбук", 150000.0, 10));
        inv.put("PROD002", new Product("PROD002", "Мышь", 3500.0, 50));
        inv.put("PROD003", new Product("PROD003", "Клавиатура", 8500.0, 30));
        inv.put("PROD004", new Product("PROD004", "Монитор", 85000.0, 15));
        inv.put("PROD005", new Product("PROD005", "Наушники", 12000.0, 25));
        return inv;
    }

    /**
     * Шаг 1: проверка наличия товара.
     */
    public CompletableFuture<Product> checkProductAvailability(Order order) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                System.out.printf("[%s] Проверка наличия товара...%n", order.getOrderId());
                Thread.sleep(1000);

                Product product = inventory.get(order.getProductId());
                if (product == null) {
                    String msg = String.format("Товар %s не найден", order.getProductId());
                    throw new RuntimeException(msg);
                }

                if (order.getQuantity() <= 0) {
                    throw new RuntimeException("Количество должно быть больше 0");
                }

                if (product.getStockQuantity() < order.getQuantity()) {
                    throw new RuntimeException("Недостаточно товара на складе");
                }

                System.out.printf("[%s] Товар найден: %s%n",
                        order.getOrderId(), product.toString());
                return product;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Прервано");
            }
        }, executor);
    }

    /**
     * Шаг 2: расчет окончательной стоимости с учетом скидок и налогов.
     */
    public CompletableFuture<Double> calculatePrice(Order order, Product product) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                System.out.printf("[%s] Расчет стоимости...%n", order.getOrderId());
                Thread.sleep(500);

                double basePrice = product.getPrice() * order.getQuantity();

                // Скидка 10% если количество > 5
                if (order.getQuantity() > 5) {
                    basePrice *= 0.9;
                }

                // Налог 12%
                double total = basePrice * 1.12;

                System.out.printf("[%s] Стоимость с учетом налога: %.2f₸%n",
                        order.getOrderId(), total);

                return total;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Прервано");
            }
        }, executor);
    }

    /**
     * Шаг 3: обработка платежа с вероятностью ошибки 10%.
     */
    public CompletableFuture<Boolean> processPayment(Order order, double amount) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                System.out.printf("[%s] Обработка платежа на сумму %.2f₸...%n",
                        order.getOrderId(), amount);
                Thread.sleep(2000);

                // 10% вероятность ошибки платежа
                if (random.nextDouble() < 0.10) {
                    System.out.printf("[%s] Платеж отклонен%n", order.getOrderId());
                    throw new RuntimeException("Payment failed");
                }

                System.out.printf("[%s] Платеж успешен%n", order.getOrderId());
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Прервано");
            }
        }, executor);
    }

    /**
     * Шаг 4: резервирование товара.
     */
    public CompletableFuture<Void> reserveProduct(Order order, Product product) {
        return CompletableFuture.runAsync(() -> {
            try {
                System.out.printf("[%s] Резервирование товара %s...%n",
                        order.getOrderId(), product.getName());
                Thread.sleep(800);

                // Простая симуляция резервирования:
                // уменьшаем количество товара в inventory
                int newQty = product.getStockQuantity() - order.getQuantity();
                Product updated = new Product(
                        product.getProductId(),
                        product.getName(),
                        product.getPrice(),
                        newQty
                );
                inventory.put(product.getProductId(), updated);

                System.out.printf("[%s] Товар зарезервирован%n", order.getOrderId());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Прервано");
            }
        }, executor);
    }

    /**
     * Шаг 5: отправка уведомления клиенту.
     */
    public CompletableFuture<Void> sendNotification(Order order, boolean success, double amount) {
        return CompletableFuture.runAsync(() -> {
            try {
                System.out.printf("[%s] Отправка уведомления на %s...%n",
                        order.getOrderId(), order.getCustomerEmail());
                Thread.sleep(1000);

                if (success) {
                    System.out.printf("[%s] Уведомление отправлено: Заказ успешно оформлен! Сумма: %.2f₸%n",
                            order.getOrderId(), amount);
                } else {
                    System.out.printf("[%s] Уведомление отправлено: Заказ не был обработан. Причина будет указана клиенту.%n",
                            order.getOrderId());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Прервано");
            }
        }, executor);
    }

    /**
     * Полный конвейер обработки одного заказа.
     */
    public CompletableFuture<OrderResult> processOrder(Order order) {
        System.out.printf("%n=== Начало обработки заказа %s ===%n", order.getOrderId());
        long startTime = System.currentTimeMillis();

        CompletableFuture<OrderResult> pipeline = checkProductAvailability(order)
                .thenCompose(product -> {
                    // ШАГ 1: расчет цены
                    CompletableFuture<Double> priceFuture = calculatePrice(order, product);

                    // ШАГ 2: обработка платежа после расчета цены
                    CompletableFuture<Boolean> paymentFuture = priceFuture
                            .thenCompose(price -> processPayment(order, price));

                    // ШАГ 3: резервирование после успешного платежа
                    CompletableFuture<Void> reserveFuture = paymentFuture
                            .thenCompose(paymentSuccess -> reserveProduct(order, product));

                    // ШАГ 4: объединяем цену и резервирование
                    CompletableFuture<Double> finalPriceFuture =
                            priceFuture.thenCombine(reserveFuture, (price, v) -> price);

                    // ШАГ 5: отправка уведомления при успехе
                    return finalPriceFuture.thenCompose(finalPrice ->
                            sendNotification(order, true, finalPrice)
                                    .thenApply(v -> new OrderResult(
                                            order.getOrderId(),
                                            true,
                                            "Заказ успешно обработан",
                                            finalPrice
                                    ))
                    );
                })
                // Таймаут 10 секунд
                .orTimeout(10, TimeUnit.SECONDS)
                // handle обрабатывает и успешный результат, и ошибку
                .handle((result, ex) -> {
                    if (ex != null) {
                        Throwable cause = ex instanceof CompletionException ? ex.getCause() : ex;
                        String message;

                        if (cause instanceof TimeoutException) {
                            message = "Обработка заказа превысила лимит времени";
                        } else if (cause.getMessage() != null) {
                            message = cause.getMessage();
                        } else {
                            message = "Неизвестная ошибка";
                        }

                        // Отправляем уведомление об ошибке (асинхронно, без ожидания)
                        sendNotification(order, false, 0.0);

                        return new OrderResult(
                                order.getOrderId(),
                                false,
                                message,
                                0.0
                        );
                    }
                    return result;
                })
                // Логирование результата
                .whenComplete((result, ex) -> {
                    long duration = System.currentTimeMillis() - startTime;
                    if (result != null && result.isSuccess() && ex == null) {
                        System.out.printf("[%s] ✓ Заказ успешно обработан за %d мс%n",
                                order.getOrderId(), duration);
                    } else {
                        String msg;
                        if (result != null) {
                            msg = result.getMessage();
                        } else if (ex != null && ex.getMessage() != null) {
                            msg = ex.getMessage();
                        } else {
                            msg = "Неизвестная ошибка";
                        }
                        System.out.printf("[%s] ✗ Ошибка обработки: %s%n",
                                order.getOrderId(), msg);
                    }
                });

        return pipeline;
    }

    /**
     * Параллельная обработка множества заказов.
     */
    public CompletableFuture<List<OrderResult>> processMultipleOrders(List<Order> orders) {
        System.out.println("\n╔══════════════════════════════════════════════╗");
        System.out.println("║ ПАРАЛЛЕЛЬНАЯ ОБРАБОТКА ЗАКАЗОВ              ║");
        System.out.println("╚══════════════════════════════════════════════╝");

        long startTime = System.currentTimeMillis();

        // Создаем список CompletableFuture для каждого заказа
        List<CompletableFuture<OrderResult>> futures = orders.stream()
                .map(this::processOrder)
                .collect(Collectors.toList());

        // allOf ожидает завершения всех future
        CompletableFuture<Void> allOf =
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));

        // После завершения всех future собираем результаты и считаем статистику
        return allOf.thenApply(v -> {
            List<OrderResult> results = futures.stream()
                    .map(CompletableFuture::join)
                    .collect(Collectors.toList());

            long duration = System.currentTimeMillis() - startTime;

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
            System.out.printf("Общее время обработки: %d мс%n", duration);
            System.out.println("═══════════════════════════════════════════════");

            return results;
        });
    }

    /**
     * Корректное завершение работы пула потоков.
     */
    public void shutdown() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                if (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
                    System.err.println("Executor не завершился");
                }
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
