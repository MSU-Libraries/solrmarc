package org.solrmarc.driver;

import static org.junit.Assert.*;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.common.SolrInputDocument;
import org.junit.Test;
import org.marc4j.marc.MarcFactory;
import org.marc4j.marc.Record;
import org.mockito.Mockito;
import org.solrmarc.index.indexer.AbstractValueIndexer;
import org.solrmarc.solr.SolrProxy;
import org.solrmarc.solr.SolrRuntimeException;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyCollection;


/**
 * Tests that when a chunk of documents is rejected by Solr, ChunkIndexerWorker's
 * split-and-retry logic resends every record in the chunk, so that only the
 * genuinely bad record(s) are lost. No network or real Solr connection is involved.
 */
public class ChunkIndexerWorkerTest
{
    /** A SolrProxy that rejects any request containing one of the "bad" ids, and records the ids it accepted. */
    private static class FakeSolrProxy extends SolrProxy
    {
        final Set<String> badIds;
        final Set<String> accepted = Collections.synchronizedSet(new HashSet<String>());

        FakeSolrProxy(Set<String> badIds)
        {
            this.badIds = badIds;
        }

        @Override
        public int addDoc(RecordAndDoc document)
        {
            return addDocs(Collections.singletonList(document));
        }

        @Override
        public int addDocs(Collection<RecordAndDoc> docQ)
        {
            for (RecordAndDoc recDoc : docQ)
            {
                if (badIds.contains(recDoc.getRec().getControlNumber()))
                {
                    throw new SolrRuntimeException("bad document", new RuntimeException("rejected"));
                }
            }
            for (RecordAndDoc recDoc : docQ)
            {
                accepted.add(recDoc.getRec().getControlNumber());
            }
            return docQ.size();
        }

        @Override public void delete(String id) { }
        @Override public void commit(boolean optimize) { }
        @Override public QueryResponse query(SolrQuery params) { return null; }
    }

    private RecordAndDoc makeRecordAndDoc(String id, int seq)
    {
        MarcFactory marcFactory = MarcFactory.newInstance();
        Record rec = marcFactory.newRecord();
        rec.addVariableField(marcFactory.newControlField("001", id));
        SolrInputDocument doc = new SolrInputDocument();
        doc.addField("id", id);

        RecordAndDoc recDoc = new RecordAndDoc(rec);
        recDoc.setDoc(doc);
        recDoc.setSeq(seq);
        return recDoc;
    }

    private static List<RecordAndDoc> chunk(int size)
    {
        MarcFactory factory = MarcFactory.newInstance();
        List<RecordAndDoc> recDocs = new ArrayList<>(size);
        for (int i = 0; i < size; i++)
        {
            Record rec = factory.newRecord();
            rec.addVariableField(factory.newControlField("001", "rec" + i));
            RecordAndDoc recDoc = new RecordAndDoc(rec);
            SolrInputDocument doc = new SolrInputDocument();
            doc.addField("id", "rec" + i);
            recDoc.setDoc(doc);
            recDocs.add(recDoc);
        }
        return recDocs;
    }

    /**
     * Sends a chunk of the given size containing one bad record, and checks that
     * every other record reached Solr and exactly one failure was counted.
     */
    private static void assertOnlyBadRecordIsLost(int chunkSize, String badId)
    {
        FakeSolrProxy solr = new FakeSolrProxy(Collections.singleton(badId));
        Indexer indexer = new Indexer(new ArrayList<AbstractValueIndexer<?>>(), solr);
        new ChunkIndexerWorker("test", chunk(chunkSize), indexer.errQ, indexer).run();

        assertEquals("records accepted for chunk of " + chunkSize, chunkSize - 1, solr.accepted.size());
        assertFalse(solr.accepted.contains(badId));
        assertEquals("records counted as sent for chunk of " + chunkSize, chunkSize - 1, indexer.getCounts()[2]);
        assertEquals("records counted as failed for chunk of " + chunkSize, 1, indexer.getSolrErrorCount());
    }

    @Test
    public void chunkSizeDivisibleByFourLosesOnlyTheBadRecord()
    {
        assertOnlyBadRecordIsLost(40, "rec7");
    }

    @Test
    public void chunkSizeNotDivisibleByFourLosesOnlyTheBadRecord()
    {
        // 42 / 4 == 10, so before the fix only 40 of the 42 records were ever retried
        assertOnlyBadRecordIsLost(42, "rec7");
        assertOnlyBadRecordIsLost(43, "rec7");
        // the last records in the chunk are the ones that used to be dropped
        assertOnlyBadRecordIsLost(41, "rec40");
    }

    @Test
    public void largeChunkThatSplitsMoreThanOnceLosesOnlyTheBadRecord()
    {
        // 1001 -> sub-chunks of 251/251/251/248 -> each > 20, so split again
        assertOnlyBadRecordIsLost(1001, "rec500");
        assertOnlyBadRecordIsLost(1001, "rec1000");
    }

    @Test
    public void smallChunkIsRetriedOneByOne()
    {
        assertOnlyBadRecordIsLost(15, "rec14");
    }

    @Test
    public void testCompletesFutureAndCleansUpInFlightOnSuccess()
    {
        SolrProxy proxy = Mockito.mock(SolrProxy.class);
        Mockito.when(proxy.addDocs(anyCollection())).thenReturn(1);
        Indexer indexer = new Indexer(Collections.emptyList(), proxy);

        RecordAndDoc recDoc = makeRecordAndDoc("rec1", 1);
        List<String> chunkIds = Collections.singletonList("rec1");
        ConcurrentHashMap<String, CompletableFuture<Void>> inFlightById = new ConcurrentHashMap<>();
        CompletableFuture<Void> chunkFuture = new CompletableFuture<>();
        inFlightById.put("rec1", chunkFuture);

        ChunkIndexerWorker worker = new ChunkIndexerWorker(
            "TestChunk-Success", Collections.singletonList(recDoc), null, indexer,
            chunkIds, inFlightById, chunkFuture
        );
        worker.run();

        assertTrue(chunkFuture.isDone());
        assertFalse(inFlightById.containsKey("rec1"));
    }

    @Test
    public void testCompletesFutureAndCleansUpInFlightOnSolrError()
    {
        SolrProxy proxy = Mockito.mock(SolrProxy.class);
        Mockito.when(proxy.addDocs(anyCollection())).thenThrow(new SolrRuntimeException("Simulated Solr failure"));
        Indexer indexer = new Indexer(Collections.emptyList(), proxy);

        RecordAndDoc recDoc = makeRecordAndDoc("rec1", 1);
        List<String> chunkIds = Collections.singletonList("rec1");
        ConcurrentHashMap<String, CompletableFuture<Void>> inFlightById = new ConcurrentHashMap<>();
        CompletableFuture<Void> chunkFuture = new CompletableFuture<>();
        inFlightById.put("rec1", chunkFuture);

        ChunkIndexerWorker worker = new ChunkIndexerWorker(
            "TestChunk-Error", Collections.singletonList(recDoc), null, indexer,
            chunkIds, inFlightById, chunkFuture
        );
        worker.run();

        assertTrue(chunkFuture.isDone());
        assertFalse(inFlightById.containsKey("rec1"));
    }

    @Test
    public void testCleanupDoesNotRemoveNewerFutureForSameId()
    {
        SolrProxy proxy = Mockito.mock(SolrProxy.class);
        Mockito.when(proxy.addDocs(anyCollection())).thenReturn(1);
        Indexer indexer = new Indexer(Collections.emptyList(), proxy);

        RecordAndDoc recDoc = makeRecordAndDoc("rec1", 1);
        List<String> chunkIds = Collections.singletonList("rec1");
        ConcurrentHashMap<String, CompletableFuture<Void>> inFlightById = new ConcurrentHashMap<>();
        CompletableFuture<Void> oldFuture = new CompletableFuture<>();
        CompletableFuture<Void> newerFuture = new CompletableFuture<>();
        // Simulate map already holding a newer chunk's future for rec1
        inFlightById.put("rec1", newerFuture);

        ChunkIndexerWorker worker = new ChunkIndexerWorker(
            "TestChunk-NewerFuture", Collections.singletonList(recDoc), null, indexer,
            chunkIds, inFlightById, oldFuture
        );
        worker.run();

        assertTrue(oldFuture.isDone());
        assertSame(newerFuture, inFlightById.get("rec1"));
    }
}
