/*
 * This code and all components (c) Copyright 2006 - 2025, Wowza Media Systems, LLC.  All rights reserved.
 * This code is licensed pursuant to the Wowza Public License version 1.0, available at www.wowza.com/legal.
 */

package com.wowza.wms.plugin.captions.whisper;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.wowza.wms.plugin.captions.audio.SpeechHandler;
import com.wowza.wms.plugin.captions.caption.Caption;
import com.wowza.wms.plugin.captions.caption.CaptionHandler;
import com.wowza.wms.plugin.captions.caption.CaptionHelper;
import com.wowza.util.StringUtils;
import com.wowza.wms.application.IApplicationInstance;
import com.wowza.wms.application.WMSProperties;
import com.wowza.wms.logging.WMSLogger;
import com.wowza.wms.logging.WMSLoggerFactory;
import com.wowza.wms.plugin.captions.whisper.model.*;
import com.wowza.wms.timedtext.model.ITimedTextConstants;
import com.wowza.wms.transcoder.model.TranscoderNativeAudioFrame;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

import static com.wowza.wms.plugin.captions.ModuleAzureSpeechToTextCaptions.PROP_DEFAULT_CAPTION_LANGUAGES;
import static com.wowza.wms.plugin.captions.ModuleCaptionsBase.*;
import static com.wowza.wms.plugin.captions.stream.DelayedStream.DEFAULT_START_DELAY;

/**
 * Talks to a Collabora WhisperLive server over WebSocket.
 *
 * Protocol summary (see whisper_live/client.py + whisper_live/backend/base.py):
 *   - On connect, send a JSON text frame with config (uid, language, model, use_vad, ...).
 *   - Server replies {message: "SERVER_READY", backend: ...} when the model is loaded.
 *   - Send audio as binary frames containing little-endian float32 PCM at 16 kHz mono.
 *   - Server pushes JSON frames: language detection, then {segments: [{start,end,text,completed},...]}.
 *
 * Only `completed: true` segments are forwarded — WhisperLive re-sends the trailing N segments
 * on every update, so we dedupe by monotonically-increasing end time.
 */
public class WhisperSpeechToTextHandler implements SpeechHandler
{
    private static final Class<WhisperSpeechToTextHandler> CLASS = WhisperSpeechToTextHandler.class;
    private static final String CLASS_NAME = CLASS.getSimpleName();

    public static final String PROP_WHISPER_SOCKET_PORT = "whisperSocketPort";
    public static final String PROP_WHISPER_SOCKET_HOST = "whisperSocketHost";
    public static final String PROP_WHISPER_MODEL = "whisperModel";
    public static final String PROP_WHISPER_USE_VAD = "whisperUseVad";
    public static final String PROP_WHISPER_LANGUAGE = "whisperLanguage";
    public static final String PROP_WHISPER_TASK = "whisperTask";
    public static final String PROP_WHISPER_SEND_LAST_N = "whisperSendLastNSegments";
    public static final String PROP_WHISPER_SAME_OUTPUT_THRESHOLD = "whisperSameOutputThreshold";
    public static final String PROP_WHISPER_NO_SPEECH_THRESH = "whisperNoSpeechThresh";

    private static final String DEFAULT_MODEL = "small.en";
    private static final boolean DEFAULT_USE_VAD = true;
    private static final String DEFAULT_TASK = "transcribe";
    private static final int DEFAULT_SEND_LAST_N = 10;
    private static final int DEFAULT_SAME_OUTPUT_THRESHOLD = 3;
    private static final double DEFAULT_NO_SPEECH_THRESH = 0.45;

    // Frames are held (not dropped) while we wait for SERVER_READY so the first words of a
    // stream survive cold model loads. setConnectionLostTimeout caps how long this can grow.
    private static final int AUDIO_BUFFER_WARN_THRESHOLD = 500;
    private static final long PRE_READY_POLL_MS = 100;

    private final LinkedBlockingQueue<ByteBuffer> audioBuffer = new LinkedBlockingQueue<>();
    private final Map<String, LinkedList<CaptionLine>> captionLines = new ConcurrentHashMap<>();

    private final WMSLogger logger;
    private final CaptionHandler captionHandler;
    private final ObjectMapper objectMapper = new ObjectMapper();

    private final String uid = UUID.randomUUID().toString();
    private final String wsHost;
    private final int wsPort;
    private final String configuredLanguage;
    private final String model;
    private final boolean useVad;
    private final String task;
    private final int sendLastNSegments;
    private final int sameOutputThreshold;
    private final double noSpeechThresh;

    private final Map<String, String> languageMap;
    private final boolean debugLog;
    private final int maxLineLength;
    private final int maxLineCount;
    private final int newLineThreshold;
    private final long delay;

    private final IApplicationInstance appInstance;

    private volatile WebSocketClient wsClient;
    private volatile boolean serverReady = false;
    private volatile String detectedLanguage = null;
    private volatile boolean doQuit = false;
    private volatile boolean outputRunning = false;
    private volatile float lastEmittedEndSec = -1f;
    private volatile long firstAudioMs = 0;
    private volatile boolean preReadyWarnLogged = false;

    private int retryCount = 0;

    public WhisperSpeechToTextHandler(IApplicationInstance appInstance, CaptionHandler captionHandler)
    {
        this.appInstance = appInstance;
        this.logger = WMSLoggerFactory.getLoggerObj(appInstance);
        this.captionHandler = captionHandler;
        WMSProperties props = appInstance.getProperties();
        this.debugLog = props.getPropertyBoolean(PROP_CAPTIONS_DEBUG_LOG, false);
        this.maxLineLength = props.getPropertyInt(PROP_MAX_CAPTION_LINE_LENGTH, CaptionHelper.defaultMaxLineLengthSBCS);
        this.maxLineCount = props.getPropertyInt(PROP_MAX_CAPTION_LINE_COUNT, 2);
        this.newLineThreshold = props.getPropertyInt(PROP_NEW_LINE_THRESHOLD, DEFAULT_NEW_LINE_THRESHOLD);
        this.delay = props.getPropertyLong(PROP_CAPTIONS_STREAM_DELAY, DEFAULT_START_DELAY);

        String languagesStr = appInstance.getTimedTextProperties().getPropertyStr(PROP_DEFAULT_CAPTION_LANGUAGES, ITimedTextConstants.LANGUAGE_ID_ENGLISH);
        languageMap = Arrays.stream(languagesStr.split(","))
                .map(String::trim)
                .filter(s -> !s.isBlank())
                .collect(Collectors.toMap(
                        s -> toLocale(s).getLanguage(),
                        s -> s,
                        (existing, replacement) -> existing));

        this.wsHost = props.getPropertyStr(PROP_WHISPER_SOCKET_HOST, "localhost");
        this.wsPort = props.getPropertyInt(PROP_WHISPER_SOCKET_PORT, 9090);
        this.configuredLanguage = props.getPropertyStr(PROP_WHISPER_LANGUAGE, "");
        this.model = props.getPropertyStr(PROP_WHISPER_MODEL, DEFAULT_MODEL);
        this.useVad = props.getPropertyBoolean(PROP_WHISPER_USE_VAD, DEFAULT_USE_VAD);
        this.task = props.getPropertyStr(PROP_WHISPER_TASK, DEFAULT_TASK);
        this.sendLastNSegments = props.getPropertyInt(PROP_WHISPER_SEND_LAST_N, DEFAULT_SEND_LAST_N);
        this.sameOutputThreshold = props.getPropertyInt(PROP_WHISPER_SAME_OUTPUT_THRESHOLD, DEFAULT_SAME_OUTPUT_THRESHOLD);
        this.noSpeechThresh = parseDoubleProp(props.getPropertyStr(PROP_WHISPER_NO_SPEECH_THRESH), DEFAULT_NO_SPEECH_THRESH);

        connect();
    }

    private static double parseDoubleProp(String value, double fallback)
    {
        if (value == null || value.isBlank())
            return fallback;
        try { return Double.parseDouble(value.trim()); }
        catch (NumberFormatException e) { return fallback; }
    }

    private void connect()
    {
        try
        {
            URI uri = new URI("ws://" + wsHost + ":" + wsPort);
            wsClient = new WebSocketClient(uri)
            {
                @Override
                public void onOpen(ServerHandshake handshake)
                {
                    logger.info(CLASS_NAME + ".onOpen[" + uid + "]: handshake=" + handshake.getHttpStatusMessage());
                    retryCount = 0;
                    sendHandshake();
                }

                @Override
                public void onMessage(String text)
                {
                    handleServerMessage(text);
                }

                @Override
                public void onClose(int code, String reason, boolean remote)
                {
                    logger.info(CLASS_NAME + ".onClose[" + uid + "]: code=" + code + " reason=" + reason + " remote=" + remote);
                    serverReady = false;
                    if (!doQuit)
                        reconnect();
                }

                @Override
                public void onError(Exception ex)
                {
                    logger.error(CLASS_NAME + ".onError[" + uid + "]: " + ex, ex);
                }
            };
            wsClient.setConnectionLostTimeout(30);
            wsClient.connect();
        }
        catch (Exception e)
        {
            wsClient = null;
            logger.error(CLASS_NAME + " error creating WhisperLive WebSocket: " + e, e);
        }
    }

    private void sendHandshake()
    {
        try
        {
            Map<String, Object> handshake = new LinkedHashMap<>();
            handshake.put("uid", uid);
            handshake.put("language", StringUtils.isEmpty(configuredLanguage) ? null : configuredLanguage);
            handshake.put("task", task);
            handshake.put("model", model);
            handshake.put("use_vad", useVad);
            handshake.put("send_last_n_segments", sendLastNSegments);
            handshake.put("no_speech_thresh", noSpeechThresh);
            handshake.put("clip_audio", false);
            handshake.put("same_output_threshold", sameOutputThreshold);
            handshake.put("enable_translation", false);
            handshake.put("target_language", null);
            handshake.put("hotwords", null);
            String json = objectMapper.writeValueAsString(handshake);
            if (debugLog)
                logger.info(CLASS_NAME + ".sendHandshake[" + uid + "]: " + json);
            wsClient.send(json);
        }
        catch (Exception e)
        {
            logger.error(CLASS_NAME + ".sendHandshake error: " + e, e);
        }
    }

    private void addExponentialDelayWithJitter()
    {
        long jitter = (long) (Math.random() * 1000);
        long baseDelay = 500;
        long sleep = baseDelay * (1L << Math.min(retryCount, 6)) + jitter;
        try
        {
            Thread.sleep(sleep);
        }
        catch (InterruptedException ie)
        {
            Thread.currentThread().interrupt();
        }
    }

    private void reconnect()
    {
        int maxRetries = 5;
        while (!doQuit && retryCount < maxRetries)
        {
            try
            {
                logger.info(CLASS_NAME + ".reconnect[" + uid + "]: attempt " + (retryCount + 1));
                if (wsClient != null)
                {
                    try { wsClient.closeBlocking(); } catch (Exception ignored) {}
                }
                addExponentialDelayWithJitter();
                connect();
                return;
            }
            catch (Exception e)
            {
                retryCount++;
                if (retryCount >= maxRetries)
                {
                    logger.error(CLASS_NAME + ".reconnect: failed after " + maxRetries + " attempts", e);
                    return;
                }
                addExponentialDelayWithJitter();
            }
        }
    }

    @Override
    public void run()
    {
        while (!doQuit)
        {
            try
            {
                if (!outputRunning)
                {
                    outputRunning = true;
                    appInstance.getVHost().getThreadPool().execute(this::processPendingCaptions);
                }
                if (wsClient == null || wsClient.isClosed())
                {
                    logger.warn(CLASS_NAME + ".run[" + uid + "]: socket not open, reconnecting");
                    reconnect();
                    continue;
                }
                if (!serverReady)
                {
                    // Hold frames in the buffer until handshake completes so cold-start speech
                    // isn't lost. setConnectionLostTimeout(30) bounds the worst case here.
                    int pending = audioBuffer.size();
                    if (!preReadyWarnLogged && pending >= AUDIO_BUFFER_WARN_THRESHOLD)
                    {
                        logger.warn(CLASS_NAME + ".run[" + uid + "]: " + pending
                                + " audio frames buffered awaiting SERVER_READY");
                        preReadyWarnLogged = true;
                    }
                    Thread.sleep(PRE_READY_POLL_MS);
                    continue;
                }
                ByteBuffer frame = audioBuffer.poll(100, TimeUnit.MILLISECONDS);
                if (frame == null)
                    continue;
                wsClient.send(int16ToFloat32LE(frame));
            }
            catch (InterruptedException ie)
            {
                Thread.currentThread().interrupt();
                break;
            }
            catch (Exception e)
            {
                if (doQuit)
                    break;
                logger.error(CLASS_NAME + ".run loop error: " + e, e);
                reconnect();
            }
        }
    }

    /** Convert little-endian signed int16 PCM bytes → little-endian float32 PCM bytes ([-1.0, 1.0]). */
    private static byte[] int16ToFloat32LE(ByteBuffer src)
    {
        byte[] in = src.array();
        int sampleCount = in.length / 2;
        ByteBuffer out = ByteBuffer.allocate(sampleCount * 4).order(ByteOrder.LITTLE_ENDIAN);
        ByteBuffer view = ByteBuffer.wrap(in).order(ByteOrder.LITTLE_ENDIAN);
        for (int i = 0; i < sampleCount; i++)
        {
            short s = view.getShort();
            out.putFloat(s / 32768.0f);
        }
        return out.array();
    }

    private void handleServerMessage(String text)
    {
        try
        {
            WhisperResponse response = objectMapper.readValue(text, WhisperResponse.class);
            logger.info(CLASS_NAME + ".handleServerMessage[" + uid + "]: " + response);


            if (response.getUid() != null && !uid.equals(response.getUid()))
            {
                logger.warn(CLASS_NAME + ".handleServerMessage: uid mismatch, got " + response.getUid());
                return;
            }

            if ("SERVER_READY".equals(response.getMessage()))
            {
                serverReady = true;
                preReadyWarnLogged = false;
                logger.info(CLASS_NAME + ".handleServerMessage[" + uid + "]: SERVER_READY backend=" + response.getBackend()
                        + " buffered=" + audioBuffer.size() + " frames");
                return;
            }
            if ("DISCONNECT".equals(response.getMessage()))
            {
                logger.info(CLASS_NAME + ".handleServerMessage[" + uid + "]: server requested DISCONNECT");
                serverReady = false;
                reconnect();
                return;
            }
            if (response.getStatus() != null)
            {
                logger.warn(CLASS_NAME + ".handleServerMessage[" + uid + "]: status=" + response.getStatus() + " message=" + response.getMessage());
                return;
            }
            if (response.getSegments() == null && response.getLanguage() != null)
            {
                detectedLanguage = response.getLanguage();
                logger.info(CLASS_NAME + ".handleServerMessage[" + uid + "]: detected language=" + detectedLanguage + " prob=" + response.getLanguageProb());
                return;
            }
            if (response.getSegments() != null)
            {
                String lang = response.getLanguage() != null ? response.getLanguage()
                        : (detectedLanguage != null ? detectedLanguage : "en");
                for (WhisperResponse.Segment seg : response.getSegments())
                {
                    if (!seg.isCompleted())
                        continue;
                    float endSec = seg.getEndSeconds();
                    if (endSec <= lastEmittedEndSec)
                        continue;
                    lastEmittedEndSec = endSec;
                    long segmentEndMs = (long) (endSec * 1000);
                    long lagMs = firstAudioMs == 0 ? -1 : (System.currentTimeMillis() - firstAudioMs) - segmentEndMs;
                    boolean inTime = lagMs >= 0 && lagMs < delay;
                    logger.info(CLASS_NAME + ".segment[" + uid + "]: '" + seg.getText().trim()
                            + "' segEnd=" + segmentEndMs + "ms lag=" + lagMs + "ms delay=" + delay
                            + "ms inTime=" + inTime);
                    ingestSegment(lang, seg.getText(), seg.getStartSeconds(), endSec);
                }
            }
        }
        catch (Exception e)
        {
            logger.error(CLASS_NAME + ".handleServerMessage parse error on '" + text + "': " + e, e);
        }
    }

    private void ingestSegment(String responseLanguage, String text, float startSec, float endSec)
    {
        if (StringUtils.isEmpty(text))
            return;

        String language = languageMap.getOrDefault(responseLanguage, responseLanguage);
        LinkedList<CaptionLine> lines = captionLines.computeIfAbsent(language, k -> new LinkedList<>());
        synchronized (lines)
        {
            Instant start = CaptionHelper.epochInstantFromMillis((long) (startSec * 1000));
            Instant end = CaptionHelper.epochInstantFromMillis((long) (endSec * 1000));

            StringBuilder sb = new StringBuilder();
            CaptionLine line = lines.peekLast();
            if (line != null && Duration.between(line.getEnd(), start).toMillis() < newLineThreshold)
            {
                sb.append(line.getText());
            }
            else
            {
                line = new CaptionLine(language);
                line.setStart(start);
                lines.add(line);
            }

            List<String> items = Arrays.stream(text.split("\\s+")).filter(s -> !s.isBlank()).toList();
            if (items.isEmpty())
                return;
            float duration = endSec - startSec;
            float perWordDuration = duration / items.size();
            for (int i = 0; i < items.size(); i++)
            {
                String item = items.get(i);
                float itemStart = startSec + (i * perWordDuration);
                float itemEnd = itemStart + perWordDuration;
                int length = sb.length();
                if (length > 0)
                {
                    if (length + 1 + item.length() > maxLineLength)
                    {
                        line.setEnd(end);
                        line.setText(sb.toString());
                        sb.setLength(0);
                        if (debugLog)
                            logger.info(CLASS_NAME + ".ingestSegment(maxLineLength): " + line);
                        line = new CaptionLine(language);
                        line.setStart(CaptionHelper.epochInstantFromMillis((long) (itemStart * 1000)));
                        lines.add(line);
                    }
                    else
                        sb.append(" ");
                }
                sb.append(item);
                end = CaptionHelper.epochInstantFromMillis((long) (itemEnd * 1000));
            }
            String finalText = sb.toString();
            if (!finalText.isEmpty())
            {
                line.setEnd(end);
                line.setText(finalText);
                if (debugLog)
                    logger.info(CLASS_NAME + ".ingestSegment(end): " + line);
            }
        }
    }

    private void processPendingCaptions()
    {
        try
        {
            List<Caption> captions = new ArrayList<>();
            for (Map.Entry<String, LinkedList<CaptionLine>> entry : captionLines.entrySet())
            {
                String language = entry.getKey();
                LinkedList<CaptionLine> lines = entry.getValue();

                synchronized (lines)
                {
                    Instant start = null;
                    Instant end = null;
                    List<String> textList = new ArrayList<>();
                    if (doQuit || lines.size() > maxLineCount || (!lines.isEmpty() && lines.peekLast().getTimeAdded() < System.currentTimeMillis() - delay / 2))
                    {
                        while (textList.size() < maxLineCount && !lines.isEmpty())
                        {
                            CaptionLine line = lines.removeFirst();
                            if (start == null)
                                start = line.getStart();
                            end = line.getEnd();
                            textList.add(line.getText());
                        }
                    }

                    if (!textList.isEmpty())
                    {
                        // todo: make trackid dynamic
                        Caption caption = new Caption(language, start, end, String.join("\n", textList), 99);
                        captions.add(caption);
                    }
                }
            }
            captions.forEach(captionHandler::handleCaption);
        }
        catch (Exception e)
        {
            logger.error(CLASS_NAME + ".processPendingCaptions: Error processing pending captions: " + captionLines, e);
        }
        finally
        {
            outputRunning = false;
        }
    }

    @Override
    public void addAudioFrame(TranscoderNativeAudioFrame frame)
    {
        if (firstAudioMs == 0)
            firstAudioMs = System.currentTimeMillis();
        audioBuffer.add(ByteBuffer.wrap(frame.buffer));
    }

    @Override
    public void close()
    {
        logger.info(CLASS_NAME + ".close[" + uid + "]");
        doQuit = true;
        if (wsClient != null)
        {
            try
            {
                wsClient.close();
            }
            catch (Exception e)
            {
                logger.error(CLASS_NAME + ".close error: " + e, e);
            }
        }
        processPendingCaptions();
    }
}
