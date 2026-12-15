//
//   Copyright 2019-2026  SenX S.A.S.
//
//   Licensed under the Apache License, Version 2.0 (the "License");
//   you may not use this file except in compliance with the License.
//   You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
//   Unless required by applicable law or agreed to in writing, software
//   distributed under the License is distributed on an "AS IS" BASIS,
//   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//   See the License for the specific language governing permissions and
//   limitations under the License.
//

package io.warp10.script;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

import org.bouncycastle.util.encoders.Base64;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.warp10.Revision;
import io.warp10.ThrowableUtils;
import io.warp10.WarpConfig;
import io.warp10.continuum.Configuration;
import io.warp10.continuum.sensision.SensisionConstants;
import io.warp10.continuum.store.Constants;
import io.warp10.script.WarpScriptStack.Macro;
import io.warp10.script.binary.ADD;
import io.warp10.script.binary.SUB;
import io.warp10.script.functions.DROP;
import io.warp10.script.functions.HUMANDURATION;
import io.warp10.script.functions.MSGFAIL;
import io.warp10.script.functions.NOW;
import io.warp10.sensision.Sensision;

public class WarpFleetMacroRepository {

  private static final Logger LOG = LoggerFactory.getLogger(WarpFleetMacroRepository.class);

  private static final MSGFAIL MSGFAIL_FUNC = new MSGFAIL(WarpScriptLib.MSGFAIL);
  private static final NOW NOW_FUNC = new NOW(WarpScriptLib.NOW);
  private static final SUB SUB_FUNC = new SUB("-");
  private static final ADD ADD_FUNC = new ADD(WarpScriptLib.ADD);
  private static final HUMANDURATION HUMANDURATION_FUNC = new HUMANDURATION(WarpScriptLib.HUMANDURATION);

  private static final String MACRO_PLACEHOLDER = "{macro}";
  private static final String MACRO_PLACEHOLDER_ENCODED = "%7Bmacro%7D";

  private static final int FINGERPRINT_UNKNOWN = -1;

  /**
   * List of macro names to avoid loops in macro loading
   */
  private static ThreadLocal<List<String>> loading = new ThreadLocal<List<String>>() {
    @Override
    protected List<String> initialValue() {
      return new ArrayList<String>();
    }
  };

  public static final String ATTRIBUTE_WARPFLEET_REPOS = "warpfleet.repos";

  /**
   * Stack attribute to disable WarpFleet resolution
   */
  public static final String ATTRIBUTE_WARPFLEET_DISABLE = "warpfleet.disable";

  /**
   * Default macro TTL in ms
   */
  private static final long DEFAULT_TTL = 600000L;

  /**
   * Lower limit for macro TTL in ms. Use this to limit how often a macro will be fetched from a repo.
   */
  private static final long DEFAULT_TTL_MIN = 60000L;

  /**
   * Upper limit for macro TTL in ms. Use this to limit to ensure macros get refreshed from a repo.
   */
  private static final long DEFAULT_TTL_MAX = 24 * 3600 * 1000L;

  /**
   * Default TTL for macros which failed to load
   */
  private static final long DEFAULT_TTL_FAILED = 10000L;

  /**
   * Default TTL for macros which were not found
   */
  private static final long DEFAULT_TTL_UNKNOWN = 0L;

  private static final int DEFAULT_READ_TIMEOUT = 10000;
  private static final int DEFAULT_CONNECT_TIMEOUT = 5000;

  private static long ttl = DEFAULT_TTL;
  private static long minttl = DEFAULT_TTL_MIN;
  private static long maxttl = DEFAULT_TTL_MAX;
  private static long failedTtl = DEFAULT_TTL_FAILED;
  private static long unknownTtl = DEFAULT_TTL_UNKNOWN;
  private static int readTimeout = DEFAULT_READ_TIMEOUT;
  private static int connectTimeout = DEFAULT_CONNECT_TIMEOUT;

  /**
   * Default list of WarpFleet repositories
   */
  private static final List<String> DEFAULT_REPOS = new ArrayList<String>();

  private static final int DEFAULT_CACHE_SIZE = 10000;

  private static Map<String,Macro> macros = null;

  private static Macro validator = null;

  private static AtomicBoolean initialized = new AtomicBoolean(false);

  public static Macro find(WarpScriptStack callingStack, String name) {

    if (!initialized.get()) {
      return null;
    }

    // Do not attempt to fetch macros remotely if the stack was instructed not to
    if (Boolean.TRUE.equals(callingStack.getAttribute(WarpFleetMacroRepository.ATTRIBUTE_WARPFLEET_DISABLE))) {
      return null;
    }

    // Reject names with relative path components in them or starting with '/'
    if (name.contains("/../") || name.contains("/./") || name.startsWith("../") || name.startsWith("./") || name.startsWith("/")) {
      return null;
    }

    Macro macro = null;

    //
    // Attempt to fetch the macro from each repository defined in the stack
    // or from the default ones if no directory is defined in the stack
    //

    List<String> repos = getRepos(callingStack);

    byte[] buf = new byte[2048];

    String macroURL = null;

    try {

      if (loading.get().contains(name)) {
        // Build the macro loading sequence
        StringBuilder seq = new StringBuilder();
        for(String macname: loading.get()) {
          if (seq.length() > 0) {
            seq.append(" >>> ");
          }
          seq.append("@");
          seq.append(macname);
        }
        throw new WarpScriptException("Invalid recursive macro loading (" + seq.toString() + ")");
      }

      loading.get().add(name);

      for (String repo: repos) {

        //
        // Check the macro cache
        //

        if (repo.contains(MACRO_PLACEHOLDER)) {
          macroURL = repo.replace(MACRO_PLACEHOLDER, name + ".mc2");
        } else {
          macroURL = repo + (repo.endsWith("/") ? "" : "/") + name + ".mc2";
        }

        synchronized(macros) {
          macro = macros.get(macroURL);

          // If force is true, force ondemand and nullify macro
          if (Boolean.TRUE.equals(WarpConfig.getThreadProperty(Configuration.THREAD_PROPERTY_MACRO_FORCE))) {
            macros.remove(macroURL);
            macro = null;
          }

          //
          // If the macro has expired, remove it from the cache
          //
          if (null != macro && macro.isExpired()) {
            macros.remove(macroURL);
            macro = null;
          }
        }

        //
        // If the macro is defined and its fingerprint is not the special value
        // used for macros which were not found in the given repo, return it.
        //

        if (null != macro && FINGERPRINT_UNKNOWN != macro.getFingerprint()) {
          return macro;
        }

        // If the macro is defined but its fingerprint is UNKNOWN, skip this repo
        if (null != macro && FINGERPRINT_UNKNOWN == macro.getFingerprint()) {
          continue;
        }

        InputStream in = null;

        MemoryWarpScriptStack stack = null;

        HttpURLConnection hconn = null;

        try {
          hconn = null;
          URL url = new URL(macroURL);
          URLConnection conn = url.openConnection();

          if (conn instanceof HttpURLConnection) {
            hconn = (HttpURLConnection) conn;
            hconn.setRequestProperty("X-Warp10-Revision", Revision.REVISION);
            hconn.setReadTimeout(readTimeout);
            hconn.setConnectTimeout(connectTimeout);
            if (null != url.getUserInfo()) {
              hconn.setRequestProperty("Authorization", "Basic " + new String(Base64.encode(url.getUserInfo().getBytes(StandardCharsets.UTF_8)), StandardCharsets.UTF_8));
            }
          } else {
            throw new IOException("Invalid URL type.");
          }

          in = conn.getInputStream();

          ByteArrayOutputStream out = new ByteArrayOutputStream();

          while(true) {
            int len = in.read(buf);

            if (len < 0) {
              break;
            }

            out.write(buf, 0, len);
          }

          byte[] data = out.toByteArray();

          StringBuilder sb = new StringBuilder();
          sb.append(" ");
          sb.append(new String(data, StandardCharsets.UTF_8));
          sb.append("\n");

          stack = new MemoryWarpScriptStack(null, null);
          // WARN(hbs): this will leak any authentication info in the stack name
          stack.setAttribute(WarpScriptStack.ATTRIBUTE_NAME, "[WarpFleetMacroRepository " + url.toString() + "]");

          stack.maxLimits();
          stack.setAttribute(WarpScriptStack.ATTRIBUTE_MACRO_NAME, name);

          //
          // Execute the code
          //
          String source = sb.toString();
          stack.execMulti(source);

          //
          // Ensure the resulting stack is one level deep and has a macro on top
          //

          if (1 != stack.depth()) {
            throw new WarpScriptException("Stack depth was not 1 after the code execution.");
          }

          if (!(stack.peek() instanceof Macro)) {
            throw new WarpScriptException("No macro was found on top of the stack.");
          }

          //
          // Store resulting macro under 'name'
          //

          macro = (Macro) stack.pop();

          long macroTtl = ttl;

          if (stack.getAttribute(WarpScriptStack.ATTRIBUTE_MACRO_TTL) instanceof Long) {
            macroTtl = ((Long) stack.getAttribute(WarpScriptStack.ATTRIBUTE_MACRO_TTL)).longValue();
          }

          if (macroTtl < minttl) {
            macroTtl = minttl;
          }
          if (macroTtl > maxttl) {
            macroTtl = maxttl;
          }

          try {
            macro.setExpiry(Math.addExact(System.currentTimeMillis(), macroTtl));
          } catch (ArithmeticException ae) {
            macro.setExpiry(Long.MAX_VALUE - 1);
          }

          macro.setSecure(true);
          macro.setNameRecursive(name);

          // Store the origin of the macro
          macro.setAttribute(WarpScriptStack.ATTRIBUTE_MACRO_ORIGIN, WarpFleetMacroRepository.class.getCanonicalName());
          // Store the base URL, without the path as it may have confidential data
          macro.setAttribute(WarpScriptStack.ATTRIBUTE_MACRO_URL, url.getProtocol() + "://" +  url.getHost() + (-1 != url.getPort() ? ":" + url.getPort() : "") + "/");

          // Store the macro source if instructed to
          if (Boolean.TRUE.equals(WarpConfig.getThreadProperty(Configuration.THREAD_PROPERTY_MACRO_SOURCE))) {
            macro.setAttribute(WarpScriptStack.ATTRIBUTE_MACRO_SOURCE, source);
          }

          synchronized(macros) {
            macros.put(macroURL, macro);
          }

          return macro;
        } catch (MalformedURLException mue) {
          //
          // We set the macro to an empty one with a specific fingerprint so we
          // don't pound the repo when attempting again to access this macro
          //
          macro = new Macro();
          macro.setFingerprint(FINGERPRINT_UNKNOWN);
          macro.setExpiry(System.currentTimeMillis() + failedTtl);
          synchronized(macros) {
            macros.put(macroURL, macro);
          }
        } catch (IOException ioe) {
          //
          // We set the macro to an empty one with a specific fingerprint so we
          // don't pound the repo when attempting again to access this macro
          //
          macro = new Macro();
          macro.setFingerprint(FINGERPRINT_UNKNOWN);
          macro.setExpiry(System.currentTimeMillis() + failedTtl);
          synchronized(macros) {
            macros.put(macroURL, macro);
          }
        } finally {
          WarpScriptStackRegistry.unregister(stack);
          if (null != in) {
            try { in.close(); } catch (Exception e) {}
          }
          if (null != hconn) {
            try { hconn.disconnect(); } catch (Exception e) {}
          }
        }
      }
    } catch (WarpScriptException wse) {
      // Replace macro with a FAIL indicating the error message
      macro = new Macro();
      macro.add("[" + System.currentTimeMillis() + "] Error while loading macro '" + name + "': " + ThrowableUtils.getErrorMessage(wse, 1024) + ", result cached for ");
      long expiry_ts = System.currentTimeMillis() + failedTtl;
      macro.add(expiry_ts * Constants.TIME_UNITS_PER_MS);
      macro.add(NOW_FUNC);
      macro.add(SUB_FUNC);
      macro.add(HUMANDURATION_FUNC);
      macro.add(ADD_FUNC);
      macro.add(MSGFAIL_FUNC);
      // Set the expiry
      macro.setExpiry(expiry_ts);
    } finally {
      loading.get().remove(loading.get().size() - 1);
    }

    //
    // If the macro was not found, replace it with a 'failed' macro so we do not pound
    // the WarpFleet repos for non existing macros
    //

    if (null == macro && unknownTtl > 0) {
      macro = new Macro();
      macro.add("[" + System.currentTimeMillis() + "] Macro '" + name + "' was not found in any of the WarpFleet repositories, result cached for ");
      long expiry_ts = System.currentTimeMillis() + unknownTtl;
      macro.add(expiry_ts * Constants.TIME_UNITS_PER_MS);
      macro.add(NOW_FUNC);
      macro.add(SUB_FUNC);
      macro.add(HUMANDURATION_FUNC);
      macro.add(ADD_FUNC);
      macro.add(MSGFAIL_FUNC);
      // Set the expiry
      macro.setExpiry(expiry_ts);
    }

    if (null != macro && null != macroURL) {
      synchronized(macros) {
        macros.put(macroURL, macro);
      }
    }

    if (null == macro || FINGERPRINT_UNKNOWN != macro.getFingerprint()) {
      return macro;
    } else {
      return null;
    }
  }

  public static void init(Properties properties) {
    String repostr = properties.getProperty(Configuration.WARPFLEET_MACROS_REPOS, Configuration.WARPFLEET_MACROS_REPOS_DEFAULT);

    if (null != repostr) {
      String[] repos = repostr.split(",");

      for (String repo: repos) {
        repo = validateRepo(repo);

        if (null != repo) {
          DEFAULT_REPOS.add(repo.trim());
        }
      }
    }

    //
    // Create macro map
    //

    final int maxcachesize = Integer.parseInt(properties.getProperty(Configuration.WARPFLEET_CACHE_SIZE, Integer.toString(DEFAULT_CACHE_SIZE)));

    WarpFleetMacroRepository.macros = new LinkedHashMap<String,Macro>() {
      @Override
      protected boolean removeEldestEntry(java.util.Map.Entry<String,Macro> eldest) {
        int size = this.size();
        Sensision.set(SensisionConstants.SENSISION_CLASS_WARPFLEET_MACROS_CACHED, Sensision.EMPTY_LABELS, size);
        return size > maxcachesize;
      }
    };

    //
    // Extract TTLs
    //

    minttl = Long.parseLong(properties.getProperty(Configuration.WARPFLEET_MACROS_TTL_MIN, Long.toString(DEFAULT_TTL_MIN)));
    maxttl = Long.parseLong(properties.getProperty(Configuration.WARPFLEET_MACROS_TTL_MAX, Long.toString(DEFAULT_TTL_MAX)));
    ttl = Long.parseLong(properties.getProperty(Configuration.WARPFLEET_MACROS_TTL, Long.toString(DEFAULT_TTL)));
    failedTtl = Long.parseLong(properties.getProperty(Configuration.WARPFLEET_MACROS_TTL_FAILED, Long.toString(DEFAULT_TTL_FAILED)));
    unknownTtl = Long.parseLong(properties.getProperty(Configuration.WARPFLEET_MACROS_TTL_UNKNOWN, Long.toString(DEFAULT_TTL_UNKNOWN)));

    readTimeout = Integer.parseInt(properties.getProperty(Configuration.WARPFLEET_TIMEOUT_READ, Integer.toString(DEFAULT_READ_TIMEOUT)));
    connectTimeout = Integer.parseInt(properties.getProperty(Configuration.WARPFLEET_TIMEOUT_CONNECT, Integer.toString(DEFAULT_CONNECT_TIMEOUT)));
    //
    // Extract validation macro
    //

    String validationMacro = properties.getProperty(Configuration.WARPFLEET_MACROS_VALIDATOR);

    if (null != validationMacro) {
      MemoryWarpScriptStack stack = new MemoryWarpScriptStack(null, null);
      stack.maxLimits();

      try {
        validator = stack.find(validationMacro.trim());
      } catch (WarpScriptException wse) {
        LOG.error("Validator macro encountered errors, no validator will be set thus refusing all URLs.", wse);
        validator = null;
      }
    }

    // If no validation macro was defined, add one which returns false
    if (null == validator) {
      LOG.warn("No validator macro, default macro will reject all URLs.");
      validator = new Macro();
      validator.add(new DROP(""));
      validator.add(false);
    }

    initialized.set(true);
  }

  public static List<String> getRepos(WarpScriptStack stack) {
    List<String> repos = (List<String>) stack.getAttribute(ATTRIBUTE_WARPFLEET_REPOS);

    if (null == repos) {
      repos = DEFAULT_REPOS;
    }

    List<String> reps = new ArrayList<String>();

    reps.addAll(repos);

    return reps;
  }

  public static void setRepos(WarpScriptStack stack, List<String> repos) {
    if (null == repos) {
      stack.setAttribute(ATTRIBUTE_WARPFLEET_REPOS, null);
    } else {
      MemoryWarpScriptStack chkstack = new MemoryWarpScriptStack(null, null);
      chkstack.maxLimits();

      List<String> validRepos = new ArrayList<String>();

      for (String repo: repos) {

        //
        // Convert host to lower case
        //

        repo = validateRepo(repo);

        if (null == repo) {
          continue;
        }

        try {
          chkstack.clear();
          chkstack.push(repo);
          chkstack.exec(validator);
          if (Boolean.TRUE.equals(chkstack.pop())) {
            validRepos.add(repo);
          }
        } catch (WarpScriptException wse) {
        }
      }

      stack.setAttribute(ATTRIBUTE_WARPFLEET_REPOS, validRepos);
    }
  }

  private static String validateRepo(String repo) {

    repo = repo.trim();

    if (repo.startsWith("http://") || repo.startsWith("https://")) {
      try {
        URL url = new URL(repo);
        // Force the host to be LC
        URI uri = new URI(url.getProtocol(), url.getUserInfo(), url.getHost().toLowerCase(), url.getPort(), url.getPath(), url.getQuery(), url.getRef());
        String canonical = uri.toString().replaceAll(WarpFleetMacroRepository.MACRO_PLACEHOLDER_ENCODED, WarpFleetMacroRepository.MACRO_PLACEHOLDER);
        repo = canonical;
      } catch (MalformedURLException|URISyntaxException e) {
        // We do not output the URL as it may leak some confidential information
        LOG.warn("Error while parsing repo URL, will be ignored.", e);
        return null;
      }
    } else {
      // Ignore non http/https URLs
      repo = null;
    }

    // Reject repos with /../ or /./ in the path so we do not accept repos
    // which will lead to cache poisoning.

    if (null != repo && (repo.contains("/../") || repo.contains("/./"))) {
      repo = null;
    }

    return repo;
  }
}
