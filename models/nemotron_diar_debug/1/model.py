"""Debug echo model: full 7-input contract, NO patch of pb_utils.

Uses only the production API:
  pb_utils.get_input_tensor_by_name(request, name).as_numpy()
If this survives, the original utils BYTES path is proven good for the
final nemotron_diarization model (real names, KIND_CPU, dynamic_batching).
"""
import json

import numpy as np
import triton_python_backend_utils as pb_utils

INPUT_NAMES = ("pcm", "sample_rate", "session_id", "mode",
               "is_first", "is_last", "t_start")


class TritonPythonModel:
    def initialize(self, args):
        try:
            import sys
            with open("/tmp/pb_diag.log", "a") as f:
                f.write("INIT syspath=%s\n" % repr(sys.path))
                f.write("INIT numpy_file=%s ver=%s\n" % (
                    np.__file__, np.__version__))
                f.write("INIT utils_file=%s\n" % (
                    getattr(pb_utils, "__file__", "?")))
        except Exception:
            pass

    def execute(self, requests):
        responses = []
        for request in requests:
            out = {}
            err = ""
            try:
                for name in INPUT_NAMES:
                    t = pb_utils.get_input_tensor_by_name(request, name)
                    if t is None:
                        out[name] = "MISSING"
                        continue
                    a = t.as_numpy()
                    info = {"shape": list(a.shape), "dtype": str(a.dtype)}
                    flat = a.reshape(-1)
                    if a.dtype == np.object_:
                        info["items"] = [
                            (x.decode("utf-8", "replace")
                             if isinstance(x, (bytes, bytearray)) else str(x))
                            for x in flat[:4]
                        ]
                    else:
                        info["head"] = [int(x) for x in flat[:8]]
                        info["len"] = int(len(flat))
                    out[name] = info
            except Exception as e:
                err = "%s: %s" % (type(e).__name__, e)
            responses.append(pb_utils.InferenceResponse(output_tensors=[
                pb_utils.Tensor("segments", np.array(
                    [json.dumps(out)], dtype=np.object_)),
                pb_utils.Tensor("stream_state", np.array(["{}"],
                                                        dtype=np.object_)),
                pb_utils.Tensor("error", np.array([err], dtype=np.object_)),
            ]))
        return responses
