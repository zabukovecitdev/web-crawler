using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Routing;
using Microsoft.AspNetCore.Routing;

namespace SamoBot.Core.Tests.Fakes;

public sealed class FakeUrlHelper(ActionContext owner) : IUrlHelper
{
    public ActionContext ActionContext { get; } = owner;

    public static string Path(string controller, string action, object? values) =>
        $"/{controller}/{action}/{string.Join('/', new RouteValueDictionary(values).Values)}";

    public string? Action(UrlActionContext actionContext) =>
        Path(actionContext.Controller ?? string.Empty, actionContext.Action ?? string.Empty, actionContext.Values);

    public string? Content(string? contentPath) => contentPath;

    public bool IsLocalUrl(string? url) => url is not null;

    public string? RouteUrl(UrlRouteContext routeContext) => null;

    public string? Link(string? routeName, object? values) => null;
}
