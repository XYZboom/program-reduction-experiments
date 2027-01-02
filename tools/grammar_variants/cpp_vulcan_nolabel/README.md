# C++ grammar variant for SFC C++ Vulcan only

`PnfCPP14Parser.g4` is the stock Perses C++ grammar resource with the two ANTLR
element labels removed:

- `namespaceBody=declarationseq` -> `declarationseq`
- `Assign val=OctalLiteral {if($val.text...)}` -> `Assign OctalLiteral {if($OctalLiteral.text...)}`

Reason: Perses/Vulcan `MinimalSparTreeGenerator.preBuildSparTreeNodeRec` has
`PersesRuleElementLabel -> TODO("Not supported yet")`; the stock C++ grammar
contains those labels and crashes the SFC C++ Vulcan path.

The variant is packaged only into:

- `tools/sfc_patched_fixed/atn_perses_cpp_nolabel.jar`
- `tools/sfc_patched_fixed/proteus_cpp_nolabel.jar`

and selected by `run_adapter.py` only when `language == "c++"` and SFC config is
`vulcan` or `vulcan_proteus`.  The original grammar and all other jars
(including baselines and `perses_orig`) are unchanged.
