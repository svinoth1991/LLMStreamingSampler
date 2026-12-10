package llmstream.jmeter;

import java.util.LinkedHashSet;
import java.util.Properties;
import java.util.Set;

import org.apache.jmeter.samplers.SampleEvent;
import org.apache.jmeter.util.JMeterUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Adds the LLM metric variables to JMeter's {@code sample_variables} property, so that every
 * result file gets them as extra columns without editing user.properties.
 *
 * <p>Runs once, when the sampler class is loaded, i.e. when a test plan that contains it is
 * opened: before any result file is created. Set {@code llmstream.auto_sample_variables=false}
 * to manage {@code sample_variables} yourself.
 */
final class SampleVariables {

    private static final Logger log = LoggerFactory.getLogger(SampleVariables.class);

    private SampleVariables() {
    }

    static void register(String[] names) {
        try {
            Properties props = JMeterUtils.getJMeterProperties();
            if (props == null
                    || !Boolean.parseBoolean(props.getProperty("llmstream.auto_sample_variables", "true"))) {
                return;
            }
            String current = props.getProperty(SampleEvent.SAMPLE_VARIABLES, "");
            Set<String> all = new LinkedHashSet<>();
            for (String s : current.split(",")) {
                if (!s.trim().isEmpty()) {
                    all.add(s.trim());
                }
            }
            int before = all.size();
            for (String n : names) {
                all.add(n);
            }
            if (all.size() == before) {
                return;
            }
            String value = String.join(",", all);
            props.setProperty(SampleEvent.SAMPLE_VARIABLES, value);
            SampleEvent.initSampleVariables();
            log.info("llmstream: sample_variables={}", value);
        } catch (RuntimeException | LinkageError e) {
            log.warn("llmstream: could not register sample_variables, add them to user.properties", e);
        }
    }
}
