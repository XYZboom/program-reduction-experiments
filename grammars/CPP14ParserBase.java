import org.antlr.v4.runtime.Parser;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.TokenStream;
import org.antlr.v4.runtime.tree.ParseTree;

public abstract class CPP14ParserBase extends Parser {
    public CPP14ParserBase(TokenStream input) {
        super(input);
    }

    public boolean IsPureSpecifierAllowed() {
        try {
            ParserRuleContext x = this._ctx;
            ParserRuleContext c = (ParserRuleContext) x.getChild(0).getChild(0);
            ParserRuleContext c2 = (ParserRuleContext) c.getChild(0);
            ParseTree p = c2.getChild(1);
            if (p == null) {
                return false;
            }
            return p instanceof CPP14Parser.ParametersAndQualifiersContext;
        } catch (Exception e) {
            return false;
        }
    }
}
