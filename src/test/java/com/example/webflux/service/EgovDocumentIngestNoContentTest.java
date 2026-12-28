package com.example.webflux.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;

import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.PDPageContentStream;
import org.apache.pdfbox.pdmodel.font.PDType1Font;
import org.apache.pdfbox.pdmodel.font.Standard14Fonts;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springaicommunity.mcp.context.McpAsyncRequestContext;
import org.springframework.ai.document.Document;
import org.springframework.ai.vectorstore.pgvector.PgVectorStore;

import com.example.webflux.etl.transformers.EgovContentFormatTransformer;
import com.example.webflux.etl.transformers.EgovDocumentChunkTransformer;
import com.example.webflux.etl.transformers.EgovPiiMaskingTransformer;
import com.example.webflux.model.DocumentMetadata;
import com.example.webflux.repository.DocumentMetadataRepository;
import com.example.webflux.service.impl.EgovDocumentIngestServiceImpl;
import com.example.webflux.util.DocumentIngestFailedException;
import com.example.webflux.util.EgovStaleVectorCleaner;
import com.example.webflux.util.NoEmbeddableContentException;

import reactor.core.publisher.Mono;

/** 임베딩할 본문이 없는 문서를 적재 성공으로 알리지 않는지 확인한다. */
class EgovDocumentIngestNoContentTest {

    private static final String FIRST_PAGE = "The first page contains enough text to create an embedding.";
    private static final String SECOND_PAGE = "The second page also contains enough text to create an embedding.";

    private final EgovDocumentChunkTransformer chunker = mock(EgovDocumentChunkTransformer.class);
    private final PgVectorStore vectorStore = mock(PgVectorStore.class);
    private final DocumentMetadataRepository repository = mock(DocumentMetadataRepository.class);
    private final EgovStaleVectorCleaner cleaner = mock(EgovStaleVectorCleaner.class);
    private final McpAsyncRequestContext ctx = mock(McpAsyncRequestContext.class);
    private EgovDocumentIngestServiceImpl service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        EgovContentFormatTransformer formatter = mock(EgovContentFormatTransformer.class);
        when(formatter.apply(anyList())).thenAnswer(i -> i.getArgument(0));
        EgovPiiMaskingTransformer masker = mock(EgovPiiMaskingTransformer.class);
        when(masker.apply(anyList())).thenAnswer(i -> i.getArgument(0));
        when(repository.findByFilenameAndChunkIndex(anyString(), anyInt())).thenReturn(Optional.empty());
        when(ctx.progress(any(Consumer.class))).thenReturn(Mono.empty());
        when(ctx.sampleEnabled()).thenReturn(Mono.just(false));

        service = new EgovDocumentIngestServiceImpl(formatter, masker, chunker, vectorStore, repository, cleaner);
    }

    @Test
    @DisplayName("청크가 없으면 실패로 끝내고 기존 벡터와 해시를 건드리지 않는다")
    void failsWithoutTouchingExistingData() {
        when(chunker.apply(anyList())).thenReturn(List.of());

        assertThatThrownBy(() -> ingest("짧은 문서"))
                .isInstanceOf(DocumentIngestFailedException.class)
                .hasMessageContaining("적재가 거부되었습니다")
                .hasMessageContaining("임베딩할 수 있는 본문이 없습니다");

        verify(cleaner, never()).deleteBySource(anyString());
        verify(vectorStore, never()).add(anyList());
        verify(repository, never()).save(any());
    }

    @Test
    @DisplayName("두 쪽 PDF 를 너무 짧은 한 쪽으로 바꾸면 적재를 거부하고 두 쪽의 벡터와 해시를 모두 보존한다")
    void rejectedPdfShrinkPreservesAllPages() throws IOException {
        indexPdf(FIRST_PAGE, SECOND_PAGE);
        when(chunker.apply(anyList())).thenReturn(List.of());

        assertThatThrownBy(() -> ingestPdf("Too short."))
                .isInstanceOf(DocumentIngestFailedException.class)
                .hasCauseInstanceOf(NoEmbeddableContentException.class)
                .hasMessageContaining("임베딩할 수 있는 본문이 없습니다");

        verifyNoInteractions(cleaner, vectorStore);
        verify(repository, never()).deleteByFilenameAndChunkIndexGreaterThanEqual(anyString(), anyInt());
        verify(repository, never()).deleteByFilename(anyString());
        verify(repository, never()).save(any());
    }

    @Test
    @DisplayName("PDF 첫 쪽이 그대로면 재임베딩 없이 사라진 둘째 쪽만 정리한다")
    void unchangedFirstPageStillRemovesPdfTail() throws IOException {
        indexPdf(FIRST_PAGE, SECOND_PAGE);

        assertThat(ingestPdf(FIRST_PAGE)).contains("임베딩을 생략합니다");

        verify(cleaner).deletePagesAfter("a.pdf", 1);
        verifyNoMoreInteractions(cleaner);
        verify(repository).deleteByFilenameAndChunkIndexGreaterThanEqual("a.pdf", 1);
        verify(repository, never()).save(any());
        verifyNoInteractions(chunker, vectorStore);
    }

    @Test
    @DisplayName("PDF 첫 쪽만 변경되고 둘째 쪽이 그대로면 둘째 쪽 뒤부터 정리한다")
    void acceptedPdfShrinkKeepsUnchangedLastPage() throws IOException {
        indexPdf(FIRST_PAGE, SECOND_PAGE, "The third page contains enough text to create an embedding.");

        assertThat(ingestPdf("The updated first page contains enough text for an embedding.", SECOND_PAGE))
                .contains("임베딩 완료 - 1개 청크");

        verify(cleaner).deletePagesAfter("a.pdf", 2);
        verify(repository).deleteByFilenameAndChunkIndexGreaterThanEqual("a.pdf", 2);
        verify(cleaner).deleteBySourceAndPage("a.pdf", 1);
        verifyNoMoreInteractions(cleaner);
        verify(vectorStore).add(anyList());
    }

    @Test
    @DisplayName("추출된 텍스트가 없으면 '변경 없음'이 아니라 실패로 끝낸다")
    void failsWhenNoTextIsExtracted() {
        assertThatThrownBy(() -> ingest("  \n "))
                .isInstanceOf(DocumentIngestFailedException.class)
                .hasMessageContaining("추출된 텍스트가 없습니다");
    }

    @Test
    @DisplayName("청크가 있으면 이전과 같이 적재하고 성공 메시지를 돌려준다")
    void succeedsWithChunks() {
        when(chunker.apply(anyList())).thenReturn(List.of(new Document("본문", Map.of("source", "a.txt"))));

        assertThat(ingest("충분히 긴 본문")).contains("임베딩 완료 - 1개 청크");

        verify(vectorStore).add(anyList());
        verify(repository).save(any());
    }

    // PDF 리더가 실제로 추출한 본문으로 저장한 해시를 다음 적재에서 조회한다.
    private void indexPdf(String... pages) throws IOException {
        when(chunker.apply(anyList())).thenAnswer(i -> i.getArgument(0));
        ingestPdf(pages);

        ArgumentCaptor<DocumentMetadata> saved = ArgumentCaptor.forClass(DocumentMetadata.class);
        verify(repository, times(pages.length)).save(saved.capture());
        List<DocumentMetadata> metadata = saved.getAllValues();
        when(repository.findByFilename("a.pdf")).thenReturn(metadata);
        for (DocumentMetadata page : metadata) {
            when(repository.findByFilenameAndChunkIndex("a.pdf", page.getChunkIndex())).thenReturn(Optional.of(page));
        }
        clearInvocations(repository, cleaner, vectorStore, chunker);
    }

    private String ingestPdf(String... pages) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (PDDocument pdf = new PDDocument()) {
            PDType1Font font = new PDType1Font(Standard14Fonts.FontName.HELVETICA);
            for (String text : pages) {
                PDPage page = new PDPage();
                pdf.addPage(page);
                try (PDPageContentStream stream = new PDPageContentStream(pdf, page)) {
                    stream.beginText();
                    stream.setFont(font, 12);
                    stream.newLineAtOffset(50, 700);
                    stream.showText(text);
                    stream.endText();
                }
            }
            pdf.save(bytes);
        }
        String content = Base64.getEncoder().encodeToString(bytes.toByteArray());
        return service.ingestDocument(ctx, "job-1", "a.pdf", content, "application/pdf").block();
    }

    private String ingest(String content) {
        return service.ingestDocument(ctx, "job-1", "a.txt", content, "text/plain").block();
    }
}
