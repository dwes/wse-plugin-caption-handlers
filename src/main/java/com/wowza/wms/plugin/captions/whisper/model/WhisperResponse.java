/*
 * This code and all components (c) Copyright 2006 - 2025, Wowza Media Systems, LLC.  All rights reserved.
 * This code is licensed pursuant to the Wowza Public License version 1.0, available at www.wowza.com/legal.
 */

package com.wowza.wms.plugin.captions.whisper.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.wowza.wms.logging.WMSLogger;
import com.wowza.wms.logging.WMSLoggerFactory;

import java.util.List;

/**
 * Top-level response object emitted by Collabora WhisperLive over WebSocket.
 * A single message can carry any of:
 *   - control: {uid, message: "SERVER_READY"|"DISCONNECT", backend}
 *   - status:  {uid, status: "WARNING"|"ERROR", message}
 *   - language detection: {uid, language, language_prob}
 *   - transcription: {uid, segments: [...]} or {uid, translated_segments: [...]}
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class WhisperResponse
{
    @JsonProperty
    private String uid;
    @JsonProperty
    private String message;
    @JsonProperty
    private String status;
    @JsonProperty
    private String backend;
    @JsonProperty
    private String language;
    @JsonProperty("language_prob")
    private Float languageProb;
    @JsonProperty
    private List<Segment> segments;
    @JsonProperty("translated_segments")
    private List<Segment> translatedSegments;

    public String getUid() { return uid; }
    public String getMessage() { return message; }
    public String getStatus() { return status; }
    public String getBackend() { return backend; }
    public String getLanguage() { return language; }
    public Float getLanguageProb() { return languageProb; }
    public List<Segment> getSegments() { return segments; }
    public List<Segment> getTranslatedSegments() { return translatedSegments; }

    @Override
    public String toString()
    {
        return "WhisperResponse{" +
                "uid='" + uid + '\'' +
                ", message='" + message + '\'' +
                ", status='" + status + '\'' +
                ", backend='" + backend + '\'' +
                ", language='" + language + '\'' +
                ", languageProb=" + languageProb +
                ", segments=" + segments +
                ", translatedSegments=" + translatedSegments +
                '}';
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Segment
    {
        private static final WMSLogger LOGGER = WMSLoggerFactory.getLogger(Segment.class);

        // WhisperLive emits start/end as strings (e.g. "0.000") via "{:.3f}".format(...) in backend/base.py
        @JsonProperty
        private String start;
        @JsonProperty
        private String end;
        @JsonProperty
        private String text;
        @JsonProperty
        private boolean completed;
        @JsonProperty
        private String speaker;

        public String getStart() { return start; }
        public String getEnd() { return end; }
        public String getText() { return text; }
        public boolean isCompleted() { return completed; }
        public String getSpeaker() { return speaker; }

        public float getStartSeconds()
        {
            if (start == null)
                return 0f;
            try { return Float.parseFloat(start); }
            catch (NumberFormatException e)
            {
                LOGGER.warn("WhisperResponse.Segment: unparseable start='" + start + "', defaulting to 0");
                return 0f;
            }
        }

        public float getEndSeconds()
        {
            if (end == null)
                return 0f;
            try { return Float.parseFloat(end); }
            catch (NumberFormatException e)
            {
                LOGGER.warn("WhisperResponse.Segment: unparseable end='" + end + "', defaulting to 0");
                return 0f;
            }
        }

        @Override
        public String toString()
        {
            return "Segment{start=" + start + ", end=" + end + ", completed=" + completed +
                    ", speaker='" + speaker + '\'' + ", text='" + text + '\'' + '}';
        }
    }
}
