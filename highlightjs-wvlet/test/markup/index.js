require('should');
const fs = require('fs');
const path = require('path');
const hljs = require('highlight.js');

// The built files, whose UMD wrapper returns the definition to CommonJS
const builds = ['wvlet.js', 'wvlet.min.js'];
const read = file => fs.readFileSync(path.join(__dirname, file), 'utf8');

for (const build of builds) {
  describe(`Wvlet Markup Tests of ${build}`, () => {
    before(() => hljs.registerLanguage('wvlet', require(`../../dist/${build}`)));
    const highlight = text => hljs.highlight(text, { language: 'wvlet' }).value;

    it('should highlight basic Wvlet syntax', () => {
      highlight(read('wvlet/basic.txt')).should.equal(read('wvlet/basic.expect.txt'));
    });

    it('should highlight block comments', () => {
      highlight("/* it's */ from t").should.equal(
        '<span class="hljs-comment">/* it&#x27;s */</span> <span class="hljs-keyword">from</span> t');
    });

    it('should not start a block comment inside a line comment', () => {
      highlight('-- data/*.json\nfrom').should.equal(
        '<span class="hljs-comment">-- data/*.json</span>\n<span class="hljs-keyword">from</span>');
    });

    it('should not take a keyword before a parenthesis for a function', () => {
      highlight('x in (1)').should.equal('x <span class="hljs-keyword">in</span> (<span class="hljs-number">1</span>)');
      highlight('concat(a)').should.equal('<span class="hljs-built_in">concat</span>(a)');
    });

    it('should highlight every keyword of the language', () => {
      const source = read('../../../wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/WvletToken.scala');
      const keywords = [...source.matchAll(/^  case \w+\s+extends WvletToken\(Keyword, "(\w+)"\)/gm)].map(m => m[1]);
      keywords.length.should.be.greaterThan(90);
      // In the middle of a line, as `test` starts a rule of its own
      keywords.filter(k => !/hljs-(keyword|literal|built_in)/.test(highlight(`, ${k}`))).should.eql([]);
    });

    it('should detect Wvlet language', () => {
      hljs.highlightAuto(read('../detect/wvlet/default.txt'), ['wvlet']).language.should.equal('wvlet');
    });
  });
}
