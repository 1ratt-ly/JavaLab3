package ua.kpi.comsys.streams;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Timeout(value = 2, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class TransactionStreamAnalyzerTest {

    private final TransactionStreamAnalyzer analyzer = new TransactionStreamAnalyzer();

    @Test
    void findsFirstTransactionAboveThreshold() {
        Transaction equal = transaction("1", 20);
        Transaction first = transaction("2", 21);
        Transaction later = transaction("3", 50);

        assertEquals(Optional.of(first), analyzer.findFirstHighValueTransaction(
                Stream.of(equal, first, later), BigDecimal.valueOf(20)));
    }

    @Test
    void returnsEmptyWhenNoTransactionExceedsThreshold() {
        assertEquals(Optional.empty(), analyzer.findFirstHighValueTransaction(
                Stream.of(transaction("1", 10), transaction("2", 20)), BigDecimal.valueOf(20)));
    }

    @Test
    void findsTransactionInInfiniteStream() {
        Stream<Transaction> stream = Stream.iterate(1, amount -> amount + 1)
                .map(amount -> transaction("tx-" + amount, amount));

        assertEquals(Optional.of(transaction("tx-4", 4)),
                analyzer.findFirstHighValueTransaction(stream, BigDecimal.valueOf(3)));
    }

    @Test
    void keepsExactBudgetAndStopsAtFirstExceededTotal() {
        Transaction first = transaction("1", 20);
        Transaction second = transaction("2", 30);
        Transaction exceeds = transaction("3", 1);
        Transaction later = transaction("4", 0);

        assertEquals(List.of(first, second), analyzer.takeTransactionsUntilBudgetExceeded(
                Stream.of(first, second, exceeds, later), BigDecimal.valueOf(50)));
    }

    @Test
    void stopsAtBudgetOnInfiniteStream() {
        Transaction item = transaction("1", 10);

        assertEquals(List.of(item, item, item), analyzer.takeTransactionsUntilBudgetExceeded(
                Stream.generate(() -> item), BigDecimal.valueOf(35)));
    }

    @Test
    void returnsOnlyCompleteBatchesOnFiniteStream() {
        Transaction first = transaction("1", 10);
        Transaction second = transaction("2", 20);
        Transaction remaining = transaction("3", 30);

        assertEquals(List.of(List.of(first, second)),
                analyzer.processBatches(Stream.of(first, second, remaining), 2, 3));
    }

    @Test
    void takesRequestedNumberOfBatchesFromInfiniteStream() {
        Stream<Transaction> stream = Stream.iterate(1, amount -> amount + 1)
                .map(amount -> transaction("tx-" + amount, amount));

        assertEquals(List.of(
                List.of(transaction("tx-1", 1), transaction("tx-2", 2)),
                List.of(transaction("tx-3", 3), transaction("tx-4", 4))
        ), analyzer.processBatches(stream, 2, 2));
    }

    @Test
    void rejectsInvalidArguments() {
        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> analyzer.findFirstHighValueTransaction(null, BigDecimal.ZERO)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> analyzer.findFirstHighValueTransaction(Stream.empty(), null)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> analyzer.takeTransactionsUntilBudgetExceeded(null, BigDecimal.ZERO)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> analyzer.takeTransactionsUntilBudgetExceeded(Stream.empty(), null)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> analyzer.processBatches(null, 1, 1)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> analyzer.processBatches(Stream.empty(), 0, 1)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> analyzer.processBatches(Stream.empty(), 1, -1))
        );
    }

    private Transaction transaction(String id, int amount) {
        return new Transaction(id, "books", BigDecimal.valueOf(amount),
                LocalDateTime.of(2026, 1, 1, 12, 0));
    }
}