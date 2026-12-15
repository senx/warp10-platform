//
//   Copyright 2026  SenX S.A.S.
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

package io.warp10.script.functions;

import java.util.LinkedHashMap;
import java.util.Map;

import io.warp10.WarpConfig;
import io.warp10.continuum.Configuration;
import io.warp10.script.MemoryWarpScriptStack;
import io.warp10.script.NamedWarpScriptFunction;
import io.warp10.script.WarpScriptException;
import io.warp10.script.WarpScriptStack;
import io.warp10.script.WarpScriptStack.Macro;
import io.warp10.script.WarpScriptStackFunction;
import io.warp10.warp.sdk.Capabilities;

/**
 * Returns the source of a macro
 */
public class MACROSRC extends NamedWarpScriptFunction implements WarpScriptStackFunction {

  public MACROSRC(String name) {
    super(name);
  }

  @Override
  public Object apply(WarpScriptStack stack) throws WarpScriptException {

    Object top = stack.pop();

    if (!(top instanceof String)) {
      throw new WarpScriptException(getName() + " expects a macro name.");
    }

    String macroName = (String) top;

    // Check the 'macrosrc' capability
    if (null == Capabilities.get(stack, WarpScriptStack.CAPABILITY_MACROSRC)) {
      throw new WarpScriptException(getName() + " missing capability '" + WarpScriptStack.CAPABILITY_MACROSRC + "'.");
    }

    String script = Capabilities.get(stack, WarpScriptStack.CAPABILITY_MACROSRC);

    try {
      MemoryWarpScriptStack stck = new MemoryWarpScriptStack(null, null);
      stck.push(macroName);
      stck.execMulti(script);

      if (0 == stck.depth() || !Boolean.TRUE.equals(stck.pop())) {
        throw new WarpScriptException(getName() + " source access prohibited by capability.");
      }
    } catch (Throwable t) {
      throw new WarpScriptException(getName() + " error while checking macro source access.", t);
    }

    try {
      WarpConfig.setThreadProperty(Configuration.THREAD_PROPERTY_MACRO_FORCE, true);
      WarpConfig.setThreadProperty(Configuration.THREAD_PROPERTY_MACRO_SOURCE, true);

      Macro macro = stack.find(macroName);

      Map<String,Object> infos = new LinkedHashMap<String,Object>();

      if (null != macro) {
        infos.put(WarpScriptStack.ATTRIBUTE_MACRO_ORIGIN, macro.getAttribute(WarpScriptStack.ATTRIBUTE_MACRO_ORIGIN));

        if (null != macro.getAttribute(WarpScriptStack.ATTRIBUTE_MACRO_SOURCE)) {
          infos.put(WarpScriptStack.ATTRIBUTE_MACRO_SOURCE, macro.getAttribute(WarpScriptStack.ATTRIBUTE_MACRO_SOURCE));
        } else {
          // No source attribute, create a snapshot
          // Note that the call to addElement may produce incorrect source if the macro contains macros which
          // are secure, only the outer macro is exposed by ignoring the secure attribute.
          Macro m = new Macro();
          for (Object elt: macro.statements()) {
            m.add(elt);
          }

          StringBuilder sb = new StringBuilder();
          SNAPSHOT.addElement(sb, m);
          infos.put(WarpScriptStack.ATTRIBUTE_MACRO_SOURCE, sb.toString());
        }
        if (null != macro.getAttribute(WarpScriptStack.ATTRIBUTE_MACRO_URL)) {
          infos.put(WarpScriptStack.ATTRIBUTE_MACRO_URL, macro.getAttribute(WarpScriptStack.ATTRIBUTE_MACRO_URL));
        }
      }

      stack.push(infos);
    } finally {
      WarpConfig.removeThreadProperty(Configuration.THREAD_PROPERTY_MACRO_FORCE);
      WarpConfig.removeThreadProperty(Configuration.THREAD_PROPERTY_MACRO_SOURCE);
    }

    return stack;
  }
}
