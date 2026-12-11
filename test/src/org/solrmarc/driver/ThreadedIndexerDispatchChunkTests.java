package org.solrmarc.driver;

import org.apache.solr.common.SolrInputDocument;
import org.junit.After;
import org.junit.Test;
import org.marc4j.marc.MarcFactory;
import org.marc4j.marc.Record;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.solrmarc.solr.SolrProxy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ThreadedIndexerDispatchChunkTests
{
    private ThreadedIndexer indexer;

    @After
    public void tearDown() throws InterruptedException
    {
        if (indexer != null)
        {
            indexer.indexerExecutor.shutdownNow();
            indexer.solrExecutor.shutdownNow();
            indexer.solrExecutor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private RecordAndDoc makeRecordAndDoc(String id, int seq, String version)
    {
        MarcFactory marcFactory = MarcFactory.newInstance();
        Record rec = marcFactory.newRecord();
        rec.addVariableField(marcFactory.newControlField("001", id));
        SolrInputDocument doc = new SolrInputDocument();
        doc.addField("id", id);
        doc.addField("version", version);

        RecordAndDoc recDoc = new RecordAndDoc(rec);
        recDoc.setDoc(doc);
        recDoc.setSeq(seq);
        return recDoc;
    }

    private void awaitSolrExecutor() throws InterruptedException
    {
        indexer.solrExecutor.shutdown();
        assertTrue("solrExecutor did not finish in time",
            indexer.solrExecutor.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testDispatchChunkDropsStaleAddsAndDeletedRecords() throws Exception
    {
        SolrProxy proxy = Mockito.mock(SolrProxy.class);
        when(proxy.addDocs(anyCollection())).thenAnswer(inv -> ((Collection<?>) inv.getArgument(0)).size());
        indexer = new ThreadedIndexer(Collections.emptyList(), proxy, 64, 16);

        indexer.recordAction("rec1", 2, false); // latest add
        indexer.recordAction("rec2", 3, true);  // superseded by delete
        indexer.recordAction("rec3", 4, false); // latest add

        List<RecordAndDoc> chunk = Arrays.asList(
            makeRecordAndDoc("rec1", 1, "v1"), // stale add -> drop
            makeRecordAndDoc("rec1", 2, "v2"), // latest -> keep
            makeRecordAndDoc("rec2", 1, "v1"), // superseded by delete -> drop
            makeRecordAndDoc("rec3", 4, "v1")  // latest -> keep
        );

        indexer.dispatchChunk(chunk);
        awaitSolrExecutor();

        ArgumentCaptor<Collection<RecordAndDoc>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(proxy).addDocs(captor.capture());

        List<RecordAndDoc> sent = new ArrayList<>(captor.getValue());
        assertEquals(2, sent.size());
        assertEquals("rec1", sent.get(0).getDoc().getFieldValue("id"));
        assertEquals("v2", sent.get(0).getDoc().getFieldValue("version"));
        assertEquals("rec3", sent.get(1).getDoc().getFieldValue("id"));
    }

    @Test
    public void testDispatchChunkDoesNothingWhenAllRecordsAreStale() throws Exception
    {
        SolrProxy proxy = Mockito.mock(SolrProxy.class);
        indexer = new ThreadedIndexer(Collections.emptyList(), proxy, 64, 16);

        indexer.recordAction("rec1", 2, false);
        indexer.recordAction("rec2", 3, true);

        List<RecordAndDoc> chunk = Arrays.asList(
            makeRecordAndDoc("rec1", 1, "v1"),
            makeRecordAndDoc("rec2", 1, "v1")
        );

        indexer.dispatchChunk(chunk);
        awaitSolrExecutor();

        verify(proxy, never()).addDocs(anyCollection());
    }

    @Test
    public void testDispatchChunkWaitsForInFlightChunkWithSameId() throws Exception
    {
        CountDownLatch v1Started = new CountDownLatch(1);
        CountDownLatch allowV1ToFinish = new CountDownLatch(1);
        CountDownLatch v2Dispatched = new CountDownLatch(1);
        List<String> events = Collections.synchronizedList(new ArrayList<>());

        SolrProxy proxy = Mockito.mock(SolrProxy.class);
        when(proxy.addDocs(anyCollection())).thenAnswer(inv -> {
            Collection<RecordAndDoc> docs = (Collection<RecordAndDoc>) inv.getArgument(0);
            String version = (String) docs.iterator().next().getDoc().getFieldValue("version");
            events.add(version + "-start");
            if ("v1".equals(version))
            {
                v1Started.countDown();
                allowV1ToFinish.await(5, TimeUnit.SECONDS);
            }
            events.add(version + "-finish");
            return docs.size();
        });

        indexer = new ThreadedIndexer(Collections.emptyList(), proxy, 64, 16);

        // Dispatch v1 and wait until it is actively inside proxy.addDocs()
        indexer.recordAction("rec1", 1, false);
        indexer.dispatchChunk(Collections.singletonList(makeRecordAndDoc("rec1", 1, "v1")));
        assertTrue("v1 did not start in time", v1Started.await(5, TimeUnit.SECONDS));

        // Record v2 as the newer version and dispatch it on another thread (should block on v1)
        indexer.recordAction("rec1", 2, false);
        Thread v2Caller = new Thread(() -> {
            indexer.dispatchChunk(Collections.singletonList(makeRecordAndDoc("rec1", 2, "v2")));
            v2Dispatched.countDown();
        });
        v2Caller.start();

        // Give v2Caller a moment to hit dep.join() and confirm it has not bypassed v1
        Thread.sleep(100);
        assertEquals(Collections.singletonList("v1-start"), events);

        // Allow v1 to finish; v2 should now proceed and complete after v1
        allowV1ToFinish.countDown();
        assertTrue("v2 dispatch did not unblock", v2Dispatched.await(5, TimeUnit.SECONDS));
        v2Caller.join(5000);
        awaitSolrExecutor();

        assertEquals(Arrays.asList("v1-start", "v1-finish", "v2-start", "v2-finish"), events);
    }

    @Test
    public void testDispatchChunkDoesNotBlockDifferentIds() throws Exception
    {
        CountDownLatch rec1Started = new CountDownLatch(1);
        CountDownLatch allowRec1ToFinish = new CountDownLatch(1);
        CountDownLatch rec2Finished = new CountDownLatch(1);

        SolrProxy proxy = Mockito.mock(SolrProxy.class);
        when(proxy.addDocs(anyCollection())).thenAnswer(inv -> {
            Collection<RecordAndDoc> docs = (Collection<RecordAndDoc>) inv.getArgument(0);
            String id = (String) docs.iterator().next().getDoc().getFieldValue("id");
            if ("rec1".equals(id))
            {
                rec1Started.countDown();
                allowRec1ToFinish.await(5, TimeUnit.SECONDS);
            }
            else if ("rec2".equals(id))
            {
                rec2Finished.countDown();
            }
            return docs.size();
        });

        indexer = new ThreadedIndexer(Collections.emptyList(), proxy, 64, 16);

        // Block rec1 in-flight
        indexer.recordAction("rec1", 1, false);
        indexer.dispatchChunk(Collections.singletonList(makeRecordAndDoc("rec1", 1, "v1")));
        assertTrue("rec1 did not start in time", rec1Started.await(5, TimeUnit.SECONDS));

        // Dispatch rec2 — should execute and complete while rec1 is still blocked
        indexer.recordAction("rec2", 2, false);
        indexer.dispatchChunk(Collections.singletonList(makeRecordAndDoc("rec2", 2, "v1")));
        assertTrue("rec2 was unexpectedly blocked by rec1", rec2Finished.await(5, TimeUnit.SECONDS));

        allowRec1ToFinish.countDown();
        awaitSolrExecutor();
    }
}
