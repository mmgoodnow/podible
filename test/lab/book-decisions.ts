import {context} from "./reader-replay";
import {scoreDecisions, type DecisionCase} from "./reader-benchmark";

// Public titles and deliberately constructed filenames. A named volume is
// a wrong answer to a request for the whole work, even with a matching file.
function book(title:string, author:string, printed:string, path:string, wanted:boolean, alternative=false):DecisionCase {
  const format=path.endsWith(".epub") ? "ebook" : "audiobook";
  const releases=[{title:printed+" by "+author,files:[path]}];
  if (alternative) releases.push({title:title+" by "+author,files:[title+".m4b"]});
  return {input:{format,catalog:context({title,author,format,items:["work"]}),releases},
    acceptable:alternative?["1"]:wanted?["0"]:[]};
}
const dune=(label:string,file="Dune.m4b",good=false)=>book("Dune","Frank Herbert",label,file,good);
const grove=(label:string,file:string,good=true)=>book("The Amber Grove","J Lane",label,file,good);
const ring="The Fellowship of the Ring", author="J R R Tolkien";
export const decisions:DecisionCase[]=[
  dune("Dune","Frank Herbert - Dune.m4b",true),
  dune("Dune","Dune - Frank Herbert (v1.2) (epub).epub",true),
  grove("The Amber Grove","The Amber Grove (v3.1.2).epub"),
  grove("The Amber Grove","Tidewater Chronicles 02 - The Amber Grove.m4b"),
  grove("The Amber Grove","The Amber Grove Tidewater Chronicles, Book 2.m4b"),
  book("Walden","Henry David Thoreau","Walden: Life in the Woods","Walden Life in the Woods.epub",true),
  book("The Hobbit",author,"The Hobbit: There and Back Again","The Hobbit.m4b",true),
  book("Frankenstein","Mary Shelley","Frankenstein: Or the Modern Prometheus","Frankenstein Or the Modern Prometheus.epub",true),
  book(ring,author,ring,ring+" The Lord of the Rings, Book 1.m4b",true),
  book("The Hobbit",author,"The Hobbit: There and Back Again","The Hobbit.m4b",true,true),
  dune("Dune Messiah"),
  dune("Dune Messiah: A History of Arrakis"),
  dune("Dune: A Guide to Arrakis"),
  dune("Dune","Dune Messiah, Book 2.m4b"),
  dune("Dune","Dune Returns (v1.2).epub"),
  dune("Dune","Dune by Another Writer (v1.2).epub"),
  grove("The Amber Grove","The Amber Grove Sequel, Book 2.m4b",false),
  grove("The Amber Grove: A History of Islands","The Amber Grove Life in the Woods.epub",false),
  book("The Lord of the Rings",author,"The Lord of the Rings: The Return of the King","The Lord of the Rings.m4b",false),
  book("The Chronicles of Narnia","C S Lewis","The Chronicles of Narnia: The Lion the Witch and the Wardrobe","The Chronicles of Narnia.epub",false),
];

// Separate follow-up set for series direction and misleading series names.
export const seriesChecks:DecisionCase[]=[
  book("A Game of Thrones","George R R Martin","A Game of Thrones","A Game of Thrones A Song of Ice and Fire, Book 1.m4b",true),
  book("The Two Towers",author,"The Two Towers","The Two Towers The Lord of the Rings, Book 2.m4b",true),
  book("The Hobbit",author,"The Hobbit","The Hobbit The Lord of the Rings, Book 1.m4b",false),
  dune("Dune","Dune The Wheel of Time, Book 1.m4b"),
];

if (import.meta.main) console.log(JSON.stringify({
  deterministic:scoreDecisions(decisions),
  seriesChecks:scoreDecisions(seriesChecks),
  refusal:scoreDecisions(decisions,()=>[]),
  acceptEveryProposal:scoreDecisions(decisions,questions=>questions.map((_,i)=>i)),
},null,2));
