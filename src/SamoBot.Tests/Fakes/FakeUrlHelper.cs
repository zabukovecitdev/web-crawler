using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Routing;
using Microsoft.AspNetCore.Routing;

namespace SamoBot.Tests.Fakes;

public sealed class FakeUrlHelper(ActionContext actionContext) : IUrlHelper
{
    public ActionContext ActionContext { get; } = actionContext;

    public static string Path(string controller, string action, object? values) =>
        $"/{controller}/{action}/{string.Join('/', new RouteValueDictionary(values).Values)}";

    public string? Action(UrlActionContext context) => Path(context.Controller ?? string.Empty, context.Action ?? string.Empty, context.Values);

    public string? Content(string? contentPath) => contentPath;

    public bool IsLocalUrl(string? url) => url is not null;

    public string? RouteUrl(UrlRouteContext routeContext) => null;

    public string? Link(string? routeName, object? values) => null;
}
