package ua.kpi.comsys.streams;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.stream.Gatherers;
import java.util.stream.Stream;
import java.util.ArrayList;
import java.util.stream.Gatherer;

public class TransactionStreamAnalyzer {

    public Optional<Transaction> findFirstHighValueTransaction(
            Stream<Transaction> stream, BigDecimal threshold
    ) {
        if (stream == null || threshold == null) {
            throw new IllegalArgumentException("Потік і поріг є обов'язковими");
        }

        return stream.filter(transaction -> transaction.amount().compareTo(threshold) > 0)
                .findFirst();
    }

    public List<Transaction> takeTransactionsUntilBudgetExceeded(
            Stream<Transaction> stream, BigDecimal maxBudget
    ) {
        if (stream == null || maxBudget == null) {
            throw new IllegalArgumentException("Потік і бюджет є обов'язковими");
        }

        return stream.sequential()
                .gather(Gatherers.<Transaction, BudgetEntry>scan(
                        () -> new BudgetEntry(null, BigDecimal.ZERO),
                        (previous, transaction) -> new BudgetEntry(
                                transaction, previous.total().add(transaction.amount()))
                ))
                .takeWhile(entry -> entry.total().compareTo(maxBudget) <= 0)
                .map(BudgetEntry::transaction)
                .toList();
    }


    public List<List<Transaction>> processBatches(
            Stream<Transaction> stream, int batchSize, int maxBatches
    ) {
        if (stream == null || batchSize <= 0 || maxBatches <= 0) {
            throw new IllegalArgumentException(
                    "Потік є обов'язковим, а розмір і кількість пакетів мають бути додатними");
        }

        var batchGatherer = Gatherer.<Transaction, List<Transaction>, List<Transaction>>ofSequential(
                ArrayList::new,
                (batch, transaction, downstream) -> {
                    batch.add(transaction);
                    if (batch.size() < batchSize) {
                        return true;
                    }

                    List<Transaction> completedBatch = List.copyOf(batch);
                    batch.clear();
                    return downstream.push(completedBatch);
                }
        );

        return stream.gather(batchGatherer)
                .limit(maxBatches)
                .toList();
    }


    private record BudgetEntry(Transaction transaction, BigDecimal total) {}
}