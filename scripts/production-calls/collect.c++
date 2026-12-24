// Let Clang join each link name (including template instantiations) to
// the declaration that a maintainer can fix. Also record declarations
// for which the compiler had no reason to emit a function.
#include <clang/AST/ASTConsumer.h>
#include <clang/AST/DeclTemplate.h>
#include <clang/AST/Mangle.h>
#include <clang/Basic/SourceManager.h>
#include <clang/Frontend/CompilerInstance.h>
#include <clang/Frontend/FrontendPluginRegistry.h>
#include <llvm/Support/FileSystem.h>
#include <llvm/Support/Path.h>

using namespace clang;
namespace {
llvm::StringRef fileName(FileEntryRef file) { return file.getName(); }
llvm::StringRef fileName(const FileEntry* file) { return file->tryGetRealPathName(); }

class Inventory final: public ASTConsumer {
  std::string output;
  void visit(DeclContext* scope, ASTNameGenerator& names, llvm::raw_ostream& out) {
    for (auto* decl: scope->decls()) {
      if (decl->isImplicit() || decl->isInvalidDecl()) continue;
      if (auto* c = dyn_cast<ClassTemplateDecl>(decl)) {
        visit(c->getTemplatedDecl(), names, out);
        for (auto* spec: c->specializations()) visit(spec, names, out);
      } else if (auto* t = dyn_cast<FunctionTemplateDecl>(decl)) {
        record(t->getTemplatedDecl(), names, out);
        for (auto* spec: t->specializations()) record(spec, names, out);
      } else if (auto* f = dyn_cast<FunctionDecl>(decl)) {
        record(f, names, out);
      } else if (auto* c = dyn_cast<CXXRecordDecl>(decl)) {
        if (!c->isLambda()) visit(c, names, out);
      } else if (auto* ns = dyn_cast<NamespaceDecl>(decl)) {
        if (!scope->isTranslationUnit() || ns->getName() == "coworkerd") visit(ns, names, out);
      }
    }
  }
  void record(FunctionDecl* f, ASTNameGenerator& names, llvm::raw_ostream& out) {
    if (f->isDeleted() || f->isDefaulted() || f->isPureVirtual() || f->isConsteval()) return;
    auto* origin = f->getTemplateInstantiationPattern(false);
    auto* d = (origin ? origin : f)->getCanonicalDecl();
    auto& sm = d->getASTContext().getSourceManager();
    auto loc = sm.getExpansionLoc(d->getLocation());
    if (loc.isInvalid() || sm.isInSystemHeader(loc)) return;
    llvm::SmallString<256> path(sm.getFilename(loc));
    llvm::sys::path::remove_dots(path, true);
    if (!path.ends_with(".h")) return;
    out << path << '\t' << sm.getSpellingLineNumber(loc) << '\t' << sm.getSpellingColumnNumber(loc)
        << '\t' << d->getQualifiedNameAsString();
    if (!f->isDependentContext() && !f->getType()->isDependentType()) {
      auto symbols = names.getAllManglings(f);
      if (symbols.empty()) symbols.push_back(names.getName(f));
      for (auto& name: symbols) out << '\t' << name;
    }
    out << '\n';
  }

public:
  explicit Inventory(std::string output): output(std::move(output)) {}
  void HandleTranslationUnit(ASTContext& ctx) override {
    if (ctx.getDiagnostics().hasErrorOccurred() || !llvm::StringRef(output).ends_with(".o")) return;
    std::error_code err;
    llvm::raw_fd_ostream out(output + ".calls", err);
    if (err) llvm::report_fatal_error("cannot write production call inventory");
    auto& sm = ctx.getSourceManager();
    for (auto i = sm.fileinfo_begin(); i != sm.fileinfo_end(); ++i) {
      if (auto path = fileName(i->first); path.ends_with(".h") &&
          (path.contains("/node/") || path.contains("/common/") || path.contains("/apiserver/"))) out << path << '\n';
    }
    ASTNameGenerator names(ctx);
    visit(ctx.getTranslationUnitDecl(), names, out);
  }
};

class Collect final: public PluginASTAction {
  ActionType getActionType() override { return AddBeforeMainAction; }
  bool ParseArgs(const CompilerInstance&, const std::vector<std::string>&) override { return true; }
  std::unique_ptr<ASTConsumer> CreateASTConsumer(CompilerInstance& ci, llvm::StringRef) override {
    return std::make_unique<Inventory>(ci.getFrontendOpts().OutputFile);
  }
};
FrontendPluginRegistry::Add<Collect> collect("production-calls", "inventory header functions");
}
