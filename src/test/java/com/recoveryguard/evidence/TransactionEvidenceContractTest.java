package com.recoveryguard.evidence;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TransactionEvidenceContractTest {
    private static final Instant T0 = Instant.parse("2027-01-01T10:00:00Z");

    private static TransactionEvidenceContract.TransactionObservation terminal(
            String id, TransactionEvidenceContract.State state) {
        return new TransactionEvidenceContract.TransactionObservation(
                id, state, "txn-topic", 0, 42L, 1, 10L, 20L, 2, T0,
                "verifier:" + id, null);
    }

    private static TransactionEvidenceContract.TransactionObservation nonTerminal(
            String id, TransactionEvidenceContract.State state, String detail) {
        return new TransactionEvidenceContract.TransactionObservation(
                id, state, "txn-topic", 0, 42L, 1, 10L, null, 2, T0,
                "coordinator:" + id, detail);
    }

    private static TransactionEvidenceContract contract(
            TransactionEvidenceContract.SourceKind sourceKind,
            List<TransactionEvidenceContract.TransactionObservation> observations) {
        return new TransactionEvidenceContract(1, "cluster-1", "rg-09-run-1", sourceKind,
                "external-source-1", observations,
                List.of("Observer does not collect or read transaction records.",
                        "Transaction markers and coordinator state do not prove record payloads."));
    }

    @Test
    void distinguishesAllFourStatesWithoutCoercingNonTerminalStates() {
        TransactionEvidenceContract evidence = contract(
                TransactionEvidenceContract.SourceKind.TRANSACTION_COORDINATOR_METADATA,
                List.of(
                        terminal("tx-committed", TransactionEvidenceContract.State.COMMITTED),
                        terminal("tx-aborted", TransactionEvidenceContract.State.ABORTED),
                        nonTerminal("tx-pending", TransactionEvidenceContract.State.PENDING,
                                "coordinator still reports ongoing transaction"),
                        nonTerminal("tx-unknown", TransactionEvidenceContract.State.UNKNOWN,
                                "coordinator state unavailable after failure")));
        assertEquals(1L, evidence.stateCounts().get(TransactionEvidenceContract.State.COMMITTED));
        assertEquals(1L, evidence.stateCounts().get(TransactionEvidenceContract.State.ABORTED));
        assertEquals(1L, evidence.stateCounts().get(TransactionEvidenceContract.State.PENDING));
        assertEquals(1L, evidence.stateCounts().get(TransactionEvidenceContract.State.UNKNOWN));
        assertFalse(evidence.independentlyVerifiesDataIntegrity());
    }

    @Test
    void onlyIndependentVerifierWithAllTerminalStatesVerifiesIntegrity() {
        TransactionEvidenceContract verifier = contract(
                TransactionEvidenceContract.SourceKind.INDEPENDENT_READ_COMMITTED_VERIFIER,
                List.of(
                        terminal("tx-1", TransactionEvidenceContract.State.COMMITTED),
                        terminal("tx-2", TransactionEvidenceContract.State.ABORTED)));
        assertTrue(verifier.independentlyVerifiesDataIntegrity());

        TransactionEvidenceContract withPending = contract(
                TransactionEvidenceContract.SourceKind.INDEPENDENT_READ_COMMITTED_VERIFIER,
                List.of(terminal("tx-1", TransactionEvidenceContract.State.COMMITTED),
                        nonTerminal("tx-2", TransactionEvidenceContract.State.PENDING,
                                "still open")));
        assertFalse(withPending.independentlyVerifiesDataIntegrity());

        TransactionEvidenceContract unknown = contract(
                TransactionEvidenceContract.SourceKind.TRANSACTION_COORDINATOR_METADATA,
                List.of(terminal("tx-1", TransactionEvidenceContract.State.COMMITTED)));
        assertFalse(unknown.independentlyVerifiesDataIntegrity(),
                "coordinator metadata alone cannot validate record integrity");
    }

    @Test
    void rejectsMalformedStateEvidenceAndMissingLimitations() {
        assertThrows(IllegalArgumentException.class, () ->
                new TransactionEvidenceContract.TransactionObservation(
                        "tx", TransactionEvidenceContract.State.COMMITTED, "topic", 0,
                        1L, 1, 1L, null, 1, T0, "ref", null));
        assertThrows(IllegalArgumentException.class, () ->
                new TransactionEvidenceContract.TransactionObservation(
                        "tx", TransactionEvidenceContract.State.COMMITTED, "topic", 0,
                        1L, 1, 1L, 2L, 1, T0, "ref", "unexpected detail"));
        assertThrows(IllegalArgumentException.class, () ->
                new TransactionEvidenceContract.TransactionObservation(
                        "tx", TransactionEvidenceContract.State.PENDING, "topic", 0,
                        1L, 1, 1L, 2L, 1, T0, "ref", "still open"));
        assertThrows(IllegalArgumentException.class, () ->
                new TransactionEvidenceContract.TransactionObservation(
                        "tx", TransactionEvidenceContract.State.UNKNOWN, "topic", 0,
                        1L, 1, null, null, 1, T0, "ref", null));
        assertThrows(IllegalArgumentException.class, () ->
                new TransactionEvidenceContract(2, "c", "w",
                        TransactionEvidenceContract.SourceKind.OTHER_EXTERNAL, "s",
                        List.of(terminal("tx", TransactionEvidenceContract.State.COMMITTED)),
                        List.of("limit")));
        assertThrows(IllegalArgumentException.class, () ->
                new TransactionEvidenceContract(1, "c", "w",
                        TransactionEvidenceContract.SourceKind.OTHER_EXTERNAL, "s",
                        List.of(terminal("tx", TransactionEvidenceContract.State.COMMITTED)),
                        List.of()));
    }
}
