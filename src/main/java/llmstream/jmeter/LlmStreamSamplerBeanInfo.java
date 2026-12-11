package llmstream.jmeter;

import java.beans.PropertyDescriptor;

import org.apache.jmeter.testbeans.BeanInfoSupport;
import org.apache.jmeter.testbeans.gui.TextAreaEditor;

public class LlmStreamSamplerBeanInfo extends BeanInfoSupport {

    private static final String DEFAULT_BODY = "{\n"
            + "  \"model\": \"llama3.2\",\n"
            + "  \"messages\": [\n"
            + "    { \"role\": \"user\", \"content\": \"Explain performance testing in 3 lines\" }\n"
            + "  ],\n"
            + "  \"stream\": true\n"
            + "}";

    public LlmStreamSamplerBeanInfo() {
        super(LlmStreamSampler.class);

        createPropertyGroup("request", new String[] {"url", "format", "headers", "body"});
        createPropertyGroup("options", new String[] {"connectTimeout", "responseTimeout", "saveResponseText"});

        PropertyDescriptor p = property("url");
        p.setValue(NOT_UNDEFINED, Boolean.TRUE);
        p.setValue(DEFAULT, "http://localhost:11434/api/chat");

        p = property("format");
        p.setValue(NOT_UNDEFINED, Boolean.TRUE);
        p.setValue(DEFAULT, "auto");
        p.setValue(NOT_OTHER, Boolean.TRUE);
        p.setValue(TAGS, new String[] {"auto", "ndjson", "sse", "anthropic", "gemini"});

        p = property("headers");
        p.setPropertyEditorClass(TextAreaEditor.class);
        p.setValue(NOT_UNDEFINED, Boolean.TRUE);
        p.setValue(DEFAULT, "");

        p = property("body");
        p.setPropertyEditorClass(TextAreaEditor.class);
        p.setValue(NOT_UNDEFINED, Boolean.TRUE);
        p.setValue(DEFAULT, DEFAULT_BODY);

        p = property("connectTimeout");
        p.setValue(NOT_UNDEFINED, Boolean.TRUE);
        p.setValue(DEFAULT, "10000");

        p = property("responseTimeout");
        p.setValue(NOT_UNDEFINED, Boolean.TRUE);
        p.setValue(DEFAULT, "300000");

        p = property("saveResponseText");
        p.setValue(NOT_UNDEFINED, Boolean.TRUE);
        p.setValue(DEFAULT, Boolean.TRUE);
    }
}
