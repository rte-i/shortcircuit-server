/**
 * Copyright (c) 2022, RTE (http://www.rte-france.com)
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package org.gridsuite.shortcircuit.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.powsybl.commons.PowsyblException;
import com.powsybl.commons.report.ReportNode;
import com.powsybl.iidm.network.*;
import com.powsybl.iidm.network.extensions.IdentifiableShortCircuit;
import com.powsybl.network.store.client.NetworkStoreService;
import com.powsybl.network.store.client.PreloadingStrategy;
import com.powsybl.sc.implementation.OpenShortCircuitProvider;
import com.powsybl.shortcircuit.BranchFault;
import com.powsybl.shortcircuit.BusFault;
import com.powsybl.shortcircuit.Fault;
import com.powsybl.shortcircuit.FaultResult;
import com.powsybl.shortcircuit.ShortCircuitAnalysisProvider;
import com.powsybl.shortcircuit.ShortCircuitAnalysisResult;
import com.powsybl.shortcircuit.ShortCircuitParameters;
import org.gridsuite.computation.s3.ComputationS3Service;
import org.gridsuite.computation.service.*;
import org.gridsuite.shortcircuit.server.PropertyServerNameProvider;
import org.gridsuite.shortcircuit.server.error.ShortCircuitException;
import org.gridsuite.shortcircuit.server.dto.ShortCircuitAnalysisStatus;
import org.gridsuite.shortcircuit.server.dto.ShortCircuitLimits;
import org.gridsuite.shortcircuit.server.dto.ShortCircuitParametersValues;
import org.gridsuite.shortcircuit.server.report.ReportMapperService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.gridsuite.shortcircuit.server.error.ShortcircuitBusinessErrorCode.BUS_OUT_OF_VOLTAGE;
import static org.gridsuite.shortcircuit.server.error.ShortcircuitBusinessErrorCode.INCONSISTENT_VOLTAGE_LEVELS;
import static org.gridsuite.shortcircuit.server.error.ShortcircuitBusinessErrorCode.MISSING_EXTENSION_DATA;
import static org.gridsuite.shortcircuit.server.service.ShortCircuitResultContext.HEADER_BUS_ID;

/**
 * @author Etienne Homer <etienne.homer at rte-france.com>
 */
@Service
public class ShortCircuitWorkerService extends AbstractWorkerService<ShortCircuitAnalysisResult, ShortCircuitRunContext, ShortCircuitParametersValues, ShortCircuitAnalysisResultService> {
    private static final Logger LOGGER = LoggerFactory.getLogger(ShortCircuitWorkerService.class);
    public static final String COMPUTATION_TYPE = "Short circuit analysis";
    private final ReportMapperService reportMapper;
    private static final List<Double> BRANCH_POSITIONS = List.of(0.000001, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.9999);
    private static final List<Integer> FAULT_RESISTANCES = IntStream.rangeClosed(0, 15).boxed().toList();
    private static final List<Fault.FaultType> FAULT_TYPES = List.of(Fault.FaultType.THREE_PHASE, Fault.FaultType.SINGLE_PHASE);

    public ShortCircuitWorkerService(NetworkStoreService networkStoreService,
                                     ReportService reportService,
                                     ExecutionService executionService,
                                     NotificationService notificationService,
                                     ShortCircuitAnalysisResultService resultService,
                                     @Autowired(required = false)
                                     ComputationS3Service computationS3Service,
                                     ObjectMapper objectMapper,
                                     ReportMapperService reportMapper,
                                     ShortCircuitObserver shortCircuitObserver,
                                     PropertyServerNameProvider propertyServerNameProvider) {
        super(networkStoreService, notificationService, reportService, resultService, computationS3Service, executionService, shortCircuitObserver, objectMapper, propertyServerNameProvider);
        this.reportMapper = reportMapper;
    }

    @Override
    protected PreloadingStrategy getNetworkPreloadingStrategy() {
        return PreloadingStrategy.ALL_COLLECTIONS_NEEDED_FOR_BUS_VIEW;
    }

    @Override
    protected ShortCircuitResultContext fromMessage(Message<String> message) {
        return ShortCircuitResultContext.fromMessage(message, objectMapper);
    }

    @Override
    protected void saveResult(Network network, AbstractResultContext<ShortCircuitRunContext> resultContext, ShortCircuitAnalysisResult result) {
        resultService.insert(resultContext.getResultUuid(),
                result,
                resultContext.getRunContext(),
                ShortCircuitAnalysisStatus.COMPLETED.name());
        uploadResultToS3(resultContext.getResultUuid(), result);
    }

    @Override
    public void preRun(ShortCircuitRunContext resultContext) {
        checkInconsistentVoltageLevels(resultContext);
        super.preRun(resultContext);
    }

    private void checkInconsistentVoltageLevels(ShortCircuitRunContext resultContext) {
        List<String> inconsistentVoltageLevels = new ArrayList<>();
        resultContext.getNetwork().getVoltageLevelStream().forEach(vl -> {
            IdentifiableShortCircuit<VoltageLevel> shortCircuitExtension = vl.getExtension(IdentifiableShortCircuit.class);
            if (shortCircuitExtension != null && shortCircuitExtension.getIpMin() > shortCircuitExtension.getIpMax()) {
                inconsistentVoltageLevels.add(vl.getId());
            }
        });
        if (!inconsistentVoltageLevels.isEmpty()) {
            resultContext.setVoltageLevelsWithWrongIsc(inconsistentVoltageLevels);
            throw new ShortCircuitException(INCONSISTENT_VOLTAGE_LEVELS, "Some voltage levels have wrong isc values. Check out the logs to find which ones");
        }
    }

    @Override
    protected void sendResultMessage(AbstractResultContext<ShortCircuitRunContext> resultContext, ShortCircuitAnalysisResult result) {
        Map<String, Object> additionalData = new HashMap<>();
        additionalData.put(HEADER_BUS_ID, resultContext.getRunContext().getBusId());

        if (result != null && !result.getFaultResults().isEmpty() && resultContext.getRunContext().getBusId() == null &&
                result.getFaultResults().stream().map(FaultResult::getStatus).allMatch(FaultResult.Status.NO_SHORT_CIRCUIT_DATA::equals)) {
            throw new ShortCircuitException(MISSING_EXTENSION_DATA, "Missing short-circuit extension data");
        }

        notificationService.sendResultMessage(resultContext.getResultUuid(), resultContext.getRunContext().getReceiver(),
                resultContext.getRunContext().getUserId(), additionalData);
    }

    @Override
    protected Map<String, Object> getDebugHeaders(AbstractResultContext<ShortCircuitRunContext> resultContext, String messageError) {
        Map<String, Object> debugHeaders = super.getDebugHeaders(resultContext, messageError);

        // --- attach bus id to distinct between a ONE_BUS and ALL_BUSES computation type
        debugHeaders.put(HEADER_BUS_ID, resultContext.getRunContext().getBusId());
        return debugHeaders;
    }

    @Override
    protected CompletableFuture<ShortCircuitAnalysisResult> getCompletableFuture(ShortCircuitRunContext runContext, String provider, UUID resultUuid) {
        List<Fault> faults = runContext.getBusId() == null ? getAllBusAndBranchFaults(runContext) : getBusFaultFromBusId(runContext);
        ShortCircuitParameters parameters = runContext.buildParameters();
        if (runContext.getDebugDir() != null) {
            parameters.setDebugDir(runContext.getDebugDir().toString());
        }
        ShortCircuitAnalysisProvider providerDelegate;
        if ("OpenShortCircuit".equalsIgnoreCase(provider)) {
            providerDelegate = new OpenShortCircuitProvider();
        } else {
            providerDelegate = ShortCircuitAnalysisProvider.findAll().stream()
                    .filter(p -> p.getName().equalsIgnoreCase(provider))
                    .findFirst()
                    .orElseThrow(() -> new PowsyblException("ShortCircuit provider not found " + provider));
        }

        LOGGER.info("ShortCircuitWorkerService -> provider request='{}' resolved='{}' faults={} busId={}",
                provider, providerDelegate.getName(), faults.size(), runContext.getBusId());

        return providerDelegate.run(runContext.getNetwork(), faults, parameters, executionService.getComputationManager(), List.of())
                .thenApply(result -> {
                    ReportNode reportNode = runContext.getReportNode();
                    if (reportNode != null) {
                        reportNode.addUntypedValue("shortcircuit-provider", providerDelegate.getName());
                    }
                    return result;
                });
    }

    private List<Fault> getAllBusAndBranchFaults(ShortCircuitRunContext context) {
        Map<String, ShortCircuitLimits> shortCircuitLimits = new HashMap<>();
        Network network = context.getNetwork();
        List<String> busIds = network.getBusView().getBusStream().map(Bus::getId).toList();
        LOGGER.info("Auto-generated bus faults on {} bus ids: {}", busIds.size(), busIds);

        List<Fault> faults = new ArrayList<>();
        for (String bus : busIds) {
            Bus busView = network.getBusView().getBus(bus);
            IdentifiableShortCircuit<VoltageLevel> shortCircuitExtension = busView != null ? busView.getVoltageLevel().getExtension(IdentifiableShortCircuit.class) : null;
            if (shortCircuitExtension != null) {
                shortCircuitLimits.put(bus, new ShortCircuitLimits(busView.getVoltageLevel().getId(), shortCircuitExtension.getIpMin(), shortCircuitExtension.getIpMax()));
            }
            for (Fault.FaultType type : FAULT_TYPES) {
                for (Integer rValue : FAULT_RESISTANCES) {
                    String faultId = String.format("BUS_%s_%s_R%d", bus, typeLabel(type), rValue);
                    faults.add(new BusFault(faultId, bus, rValue, 0.0, Fault.ConnectionType.SERIES, type));
                }
            }
        }

        network.getLines().forEach(line -> {
            for (Fault.FaultType type : FAULT_TYPES) {
                for (Integer rValue : FAULT_RESISTANCES) {
                    for (Double position : BRANCH_POSITIONS) {
                        String faultId = String.format("BRANCH_%s_%s_R%d_POS%.4f", line.getId(), typeLabel(type), rValue, position);
                        faults.add(new BranchFault(faultId, line.getId(), rValue, 0.0, Fault.ConnectionType.SERIES, type, position));
                    }
                }
            }
        });

        context.setShortCircuitLimits(shortCircuitLimits);
        return faults;
    }

    private List<Fault> getBusFaultFromBusId(ShortCircuitRunContext context) {
        String busId = context.getBusId();
        Identifiable<?> identifiable = context.getNetwork().getIdentifiable(busId);
        Map<String, ShortCircuitLimits> shortCircuitLimits = new HashMap<>();

        if (identifiable instanceof BusbarSection busbarSection) {
            Bus bus = busbarSection.getTerminal().getBusView().getBus();
            if (bus == null) {
                throw new ShortCircuitException(BUS_OUT_OF_VOLTAGE, "Selected bus is out of voltage");
            }
            IdentifiableShortCircuit<VoltageLevel> shortCircuitExtension = ((BusbarSection) identifiable).getTerminal().getBusView().getBus().getVoltageLevel().getExtension(IdentifiableShortCircuit.class);
            if (shortCircuitExtension != null) {
                shortCircuitLimits.put(bus.getId(), new ShortCircuitLimits(bus.getVoltageLevel().getId(), shortCircuitExtension.getIpMin(), shortCircuitExtension.getIpMax()));
            }
            context.setShortCircuitLimits(shortCircuitLimits);
            return List.of(new BusFault(bus.getId(), bus.getId()));
        }

        if (identifiable instanceof Bus bus) {
            String busIdFromBusView = bus.getVoltageLevel().getBusView().getMergedBus(busId).getId();
            IdentifiableShortCircuit<VoltageLevel> shortCircuitExtension = bus.getVoltageLevel().getBusView().getMergedBus(busId).getVoltageLevel().getExtension(IdentifiableShortCircuit.class);
            if (shortCircuitExtension != null) {
                shortCircuitLimits.put(busIdFromBusView, new ShortCircuitLimits(bus.getVoltageLevel().getId(), shortCircuitExtension.getIpMin(), shortCircuitExtension.getIpMax()));
            }
            context.setShortCircuitLimits(shortCircuitLimits);
            return List.of(new BusFault(busIdFromBusView, busIdFromBusView));
        }
        throw new NoSuchElementException("No bus found for bus id " + busId);
    }

    protected String getComputationType() {
        return COMPUTATION_TYPE;
    }

    private static String typeLabel(Fault.FaultType type) {
        return type == Fault.FaultType.THREE_PHASE ? "TP" : "SP";
    }

    private void uploadResultToS3(UUID resultUuid, ShortCircuitAnalysisResult result) {
        if (computationS3Service == null) {
            return;
        }
        Path tempFile = null;
        try {
            tempFile = Files.createTempFile("shortcircuit-result-" + resultUuid, ".json");
            objectMapper.writeValue(tempFile.toFile(), result);
            String key = resultUuid + "/shortcircuit-result.json";
            computationS3Service.uploadFile(tempFile, key, "shortcircuit-result.json");
            LOGGER.info("Uploaded short-circuit result {} to S3 key {}", resultUuid, key);
        } catch (Exception e) {
            LOGGER.warn("Failed to upload short-circuit result {} to S3: {}", resultUuid, e.getMessage());
        } finally {
            if (tempFile != null) {
                try {
                    Files.deleteIfExists(tempFile);
                } catch (Exception ignored) {
                    // best effort cleanup
                }
            }
        }
    }

    @Bean
    @Override
    public Consumer<Message<String>> consumeRun() {
        return super.consumeRun();
    }

    @Bean
    @Override
    public Consumer<Message<String>> consumeCancel() {
        return super.consumeCancel();
    }

    @Override
    public void postRun(ShortCircuitRunContext runContext, AtomicReference<ReportNode> rootReportNode, ShortCircuitAnalysisResult ignoredResult) {
        if (runContext.getReportInfos().reportUuid() != null) {
            final ReportNode report = this.reportMapper.map(rootReportNode.get(), runContext);
            observer.observe("report.send", runContext, () -> reportService.sendReport(runContext.getReportInfos().reportUuid(), report));
        }
    }

    @Override
    protected void handleNonCancellationException(AbstractResultContext<ShortCircuitRunContext> resultContext, Exception exception, AtomicReference<ReportNode> rootReporter) {
        if (exception instanceof ShortCircuitException shortCircuitException && shortCircuitException.getBusinessErrorCode() == INCONSISTENT_VOLTAGE_LEVELS) {
            postRun(resultContext.getRunContext(), rootReporter, null);
            sendResultMessage(resultContext, null);
        }
        resultService.insertStatus(Collections.singletonList(resultContext.getResultUuid()), ShortCircuitAnalysisStatus.FAILED);
    }
}
